"""Regression checks for the loopback benchmark, including python -O."""
import asyncio
from collections import Counter
from contextlib import chdir
import json
from pathlib import Path
import runpy
import socket
import subprocess
import tempfile
import unittest
from unittest.mock import Mock, patch

from latency_compare import ARMS, measure
from paired import netem_stats, valid_batch
from performance_report import median_interval, read_sample
from resource_load import probe, read_tag, receive, steady_probes


class LabTests(unittest.IsolatedAsyncioTestCase):
    def test_only_unsupported_manual_tuning_retries(self):
        script = Path(__file__).resolve().with_name("lab.py")
        with tempfile.TemporaryDirectory() as tmp, chdir(tmp):
            root = Path("fixtures/lab-pki")
            root.mkdir(parents=True)
            with patch("socket.socket"):
                start = runpy.run_path(str(script))["start"]
            cfg = root / "server.toml"
            failed = subprocess.CompletedProcess([], 1, stderr="unknown field `manual_tuning`")
            with patch("subprocess.run", side_effect=[failed, Mock()]) as check, \
                    patch("subprocess.Popen") as launch:
                start("server")
                self.assertEqual(check.call_count, 2)
                launch.assert_called_once()
                self.assertNotIn("manual_tuning", cfg.read_text())
            failed = subprocess.CompletedProcess([], 1, stderr="unknown field `other`")
            with patch("subprocess.run", return_value=failed) as check, \
                    patch("subprocess.Popen") as launch, patch("sys.stderr"):
                with self.assertRaises(subprocess.CalledProcessError):
                    start("server")
                check.assert_called_once()
                launch.assert_not_called()
                self.assertIn("manual_tuning = true", cfg.read_text())

    async def test_echo_requires_exact_data_and_eof(self):
        # Loading the lab writes a new token. Keep it away from active fixtures.
        script = Path(__file__).resolve().with_name("lab.py")
        with tempfile.TemporaryDirectory() as tmp, chdir(tmp):
            Path("fixtures/lab-pki").mkdir(parents=True)
            # The mocked stream does not need lab.py's real port reservations.
            with patch("socket.socket"):
                transfer = runpy.run_path(str(script))["transfer"]
        for reply, error in [(b"ping", None), (b"pong", AssertionError),
                             (b"ping!", AssertionError), (b"pin", asyncio.IncompleteReadError)]:
            reader = asyncio.StreamReader()
            reader.feed_data(reply)
            reader.feed_eof()
            writer = Mock(spec=asyncio.StreamWriter)
            with self.subTest(reply=reply), patch("os.urandom", return_value=b"ping"), \
                    patch("asyncio.open_connection", return_value=(reader, writer)):
                if error is None:
                    await transfer(4)
                    self.assertTrue(reader.at_eof())
                else:
                    with self.assertRaises(error):
                        await transfer(4)
                writer.close.assert_called_once()


class WorkloadTests(unittest.TestCase):
    def setUp(self):
        self.sender, self.receiver = socket.socketpair()
        for sock in (self.sender, self.receiver):
            self.addCleanup(sock.close)
            sock.settimeout(1)

    def test_partial_transfer(self):
        self.sender.sendall(b"abc")
        self.sender.shutdown(socket.SHUT_WR)
        with self.assertRaisesRegex(EOFError, "2 bytes missing"):
            receive(self.receiver, 5, 2)

    def test_complete_transfer(self):
        self.sender.sendall(b"abc")
        receive(self.receiver, 3, 2)
        self.assertGreaterEqual(probe(self.sender, self.receiver), 0)

    def test_wrong_probe_response(self):
        self.sender.sendall(b"y")
        with self.assertRaisesRegex(ValueError, "probe response"):
            probe(self.sender, self.receiver)

    def test_equal_coverage_and_paired_order(self):
        users = list(range(128))

        def verify(end, user):
            self.assertEqual(end, user)
            return user

        with patch("resource_load.probe", new=verify):
            samples = steady_probes(users, users, 42)
            self.assertEqual(samples, steady_probes(users, users, 42))
            self.assertNotEqual(samples, steady_probes(users, users, 43))
        self.assertEqual(len(samples), 79 * 128)
        for i in range(0, len(samples), 128):
            self.assertEqual(sorted(samples[i:i+128]), users)

    def test_tags(self):
        batch, ends = range(64, 66), {}
        self.sender.sendall((65).to_bytes(4))
        index = read_tag(self.receiver, batch, ends)
        self.assertEqual(index, 65)
        ends[index] = self.receiver
        for bad in (65, 66, 63):
            self.sender.sendall(bad.to_bytes(4))
            with self.assertRaises(ValueError):
                read_tag(self.receiver, batch, ends)
        self.sender.sendall(b"ab")
        self.sender.shutdown(socket.SHUT_WR)
        with self.assertRaises(EOFError):
            read_tag(self.receiver, batch, ends)


class ReportTests(unittest.TestCase):
    def test_interleaved_probes_balance_order_and_cover_identical_streams(self):
        links = {arm: [(i, i) for i in range(128)] for arm in ARMS}
        with patch("latency_compare.probe", new=lambda backend, user: backend):
            trial = measure(links, 142)
        orders = Counter(trial["order"])
        self.assertEqual(len(orders), 6)
        self.assertEqual(len(set(orders.values())), 1)
        baseline = trial["one_way_ms"]["base"]
        self.assertGreaterEqual(len(baseline), 10_000)
        for arm in ARMS:
            self.assertEqual(trial["one_way_ms"][arm], baseline)
            self.assertEqual(trial["quantiles_ms"][arm]["p99"], 126)

    def test_median_interval_uses_launch_pairs(self):
        self.assertIsNone(median_interval([1, 2, 3, 4, 5]))
        self.assertEqual(median_interval([3, -1, 2, 7, 0, 5]), [-1, 7])
        self.assertEqual(median_interval(list(reversed(range(10)))), [1, 8])

    def test_repeated_delivery_is_separate_and_complete(self):
        sample = dict(stable=2, seconds=4, Mbps=134.217728, cpu_cores=0.25, rss_MiB=10,
                      handles_or_fds=9, p50_ms=9, p95_ms=9, p99_ms=9, one_way_ms=[1, 9],
                      probe_seed=142, steady_one_way_ms=list(range(1, 10001)))
        with tempfile.TemporaryDirectory() as tmp:
            log = Path(tmp) / "trial.log"
            log.write_text(json.dumps(sample), encoding="utf-8")
            result = read_sample(log, 2, probe_seed=142)
            self.assertEqual(result["p99_ms"], 9)
            self.assertEqual(result["steady_p95_ms"], 9500)
            self.assertEqual(result["steady_p99_ms"], 9900)
            for change in ({"probe_seed": 1}, {"steady_one_way_ms": [0] * 9999},
                           {"steady_one_way_ms": [0] * 9999 + [float("inf")]},
                           {"one_way_ms": []}):
                log.write_text(json.dumps(sample | change), encoding="utf-8")
                with self.assertRaises(ValueError):
                    read_sample(log, 2, probe_seed=142)

    def test_nested_latency_allows_only_rounding_slack(self):
        batch = dict(users=1, blocks=1, seconds=1, mbps=4.194304)
        for latency, expected in [(9999, False), (1000.1, False), (1000.05, True), (999, True)]:
            with self.subTest(latency=latency):
                self.assertEqual(valid_batch(batch | {"latency_ms": [latency]}, 1, 1), expected)

    def test_batch_rate_matches_verified_transfer(self):
        batch = dict(users=4, blocks=64, seconds=0.8763799190000015,
                     mbps=1225.2013090683315, latency_ms=[1, 2, 3, 4])
        self.assertTrue(valid_batch(batch, 4, 64))
        for change in ({"seconds": batch["seconds"] * 2}, {"mbps": batch["mbps"] * 2},
                       {"latency_ms": [0, False, 2, 3]}, {"latency_ms": [1]},
                       {"mbps": float("inf")}, {"seconds": None}, {"blocks": 64.0}):
            with self.subTest(change=change):
                self.assertFalse(valid_batch(batch | change, 4, 64))
        warmup = dict(users=1, blocks=1, seconds=1, mbps=4.194304, latency_ms=[0])
        self.assertTrue(valid_batch(warmup, 1, 1))
        for key in ("users", "blocks", "seconds"):
            self.assertFalse(valid_batch(warmup | {key: True}, 1, 1))

    def test_netem_counters_are_queue_specific(self):
        config = "qdisc netem 30: parent 1:3 limit 8192 delay 80ms loss 1% seed 81\n"
        counters = " Sent 2801080 bytes 2517 pkt (dropped 15, overlimits 0 requeues 0)\n"
        other = "qdisc prio 1: root\n Sent 8357896 bytes 7168 pkt (dropped 987, overlimits 0)\n"
        for text in (config + counters + other, other + config + counters):
            self.assertEqual(netem_stats(text, 80, 1, 81, True, "trial"), (15, "81"))
        for text in (other, config + other, config,
                     config + counters.replace("2517 pkt", "0 pkt"),
                     config.replace("80ms", "10ms") + counters,
                     config.replace("1%", "5%") + counters,
                     config.replace("81\n", "82\n") + counters,
                     (config + counters) * 2):
            with self.subTest(text=text), self.assertRaises(ValueError):
                netem_stats(text, 80, 1, 81, True, "trial")

    def test_legacy_netem_seed(self):
        text = ("qdisc netem 30: parent 1:3 limit 8192 delay 10ms seed 7842\n"
                " Sent 1000 bytes 5 pkt (dropped 0, overlimits 0 requeues 0)\n")
        self.assertEqual(netem_stats(text, 10, 0, 81, False, "trial"), (0, "7842"))

    def test_samples(self):
        sample = dict(stable=2, seconds=4, Mbps=134.217728, cpu_cores=0.25, rss_MiB=10,
                      handles_or_fds=9, p50_ms=0, p95_ms=1, p99_ms=2)
        with tempfile.TemporaryDirectory() as tmp:
            log = Path(tmp) / "trial.log"
            line = json.dumps(sample) + "\n"
            log.write_text("opened 2\n" + line, encoding="utf-8")
            self.assertEqual(read_sample(log, 2)["cpu_seconds"], 1)
            raw = sample | {"one_way_ms": [2, 1], "p50_ms": 2, "p95_ms": 2}
            log.write_text(json.dumps(raw), encoding="utf-8")
            self.assertEqual(read_sample(log, 2)["one_way_ms"], [2, 1])
            for values in ([1], [1, False], [1, 3], [1, float("nan")]):
                log.write_text(json.dumps(raw | {"one_way_ms": values}), encoding="utf-8")
                with self.assertRaises(ValueError):
                    read_sample(log, 2)
            with self.assertRaisesRegex(ValueError, "transfer size"):
                read_sample(log, 2, paced=True)
            paced = sample | {"seconds": 30.1989888, "Mbps": 1000}
            log.write_text(json.dumps(paced), encoding="utf-8")
            self.assertEqual(read_sample(log, 2, paced=True)["Mbps"], 1000)
            for content in ("", line * 2, '{"stable":2}', json.dumps(sample | {"stable": 1}),
                            json.dumps(sample | {"Mbps": 20}),
                            json.dumps(sample | {"seconds": 0}), json.dumps(sample | {"p95_ms": 3}),
                            json.dumps(sample | {"Mbps": float("nan")})):
                with self.subTest(content=content), self.assertRaises(ValueError):
                    log.write_text(content, encoding="utf-8")
                    read_sample(log, 2)


if __name__ == "__main__":
    unittest.main()
