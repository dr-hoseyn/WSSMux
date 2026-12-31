import io
import json
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import patch

from scripts import wsmux_watch as watch


class WatchTests(unittest.TestCase):
    def test_pid_reuse_starts_a_private_baseline(self):
        for field in ("process_start_ticks", "status_instance"):
            with self.subTest(field=field), tempfile.TemporaryDirectory() as tmp:
                path = Path(tmp) / "status.json"
                data = dict(protocol="wsmux", role="client", unix=10, pid=1, reconnects=0)
                path.write_text(json.dumps(dict(data, **{field: 100})))
                first = watch.sample(path)
                path.write_text(json.dumps(dict(data, unix=11, **{field: 200})))
                second = watch.sample(path)
                output = io.StringIO()
                now = 0

                def advance(seconds):
                    nonlocal now
                    now += seconds

                with (patch("sys.argv", ["watch", str(path), "--events", "--seconds", "2"]),
                      patch.object(watch, "sample", side_effect=[first, second]),
                      patch.object(watch.time, "sleep", advance),
                      patch.object(watch.time, "monotonic", lambda: now),
                      redirect_stdout(output)):
                    watch.main()
                self.assertEqual([json.loads(line) for line in output.getvalue().splitlines()],
                                 [dict(unix=t, role="client", changes={"baseline": True})
                                  for t in (10, 11)])
                self.assertNotIn(field, second[1])

    def test_stopped_without_carrier_changes(self):
        row = dict(role="client", state="running", unix=10, carriers=0)
        event = watch.event_for(row, dict(row, state="stopped"))
        self.assertEqual(event["state"]["state"], "stopped")

    def test_carrier_loss_without_a_counter_change(self):
        old = dict(unix=100, role="client", carriers=1, recovering_carriers=0)
        new = dict(old, unix=101, carriers=0, recovering_carriers=1)
        self.assertEqual(watch.event_for(old, new)["state"],
                         {"carriers": 0, "recovering_carriers": 1})
        self.assertIsNone(watch.event_for(new, dict(new, unix=102)))

    def test_prepared_link_and_dial_counters(self):
        old = {
            "protocol": "wsmux",
            "role": "client",
            "unix": 2,
            "pid": 42,
            "token": "private",
            "standby_opened": 2,
            "standby_taken": 1,
            "migration_queue_ms": 21,
            "migration_dial_ms": 123,
        }
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "status.json"
            path.write_text(json.dumps(old), encoding="utf-8")
            identity, row = watch.sample(path)
        self.assertEqual(identity, (42, None, None))
        self.assertNotIn("token", row)
        self.assertNotIn("pid", row)
        after = dict(
            row,
            unix=3,
            standby_opened=3,
            standby_taken=2,
            migration_queue_ms=23,
            migration_dial_ms=155,
        )
        self.assertEqual(
            watch.changes(row, after),
            {
                "standby_opened": 1,
                "standby_taken": 1,
                "migration_queue_ms": 2,
                "migration_dial_ms": 32,
            },
        )
        self.assertEqual(
            watch.changes(after, dict(after, unix=4, standby_taken=0)),
            {"baseline": True},
        )

    def test_cancelled_repair_records_waits_without_a_timeout(self):
        base = {"role": "client", "unix": 5, "protocol": "wsmux"}
        values = {
            "repair_verification_ms": 325,
            "repair_grace_ms": 27,
            "repair_cancelled": 1,
        }
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "status.json"
            path.write_text(json.dumps(dict(base, **values)), encoding="utf-8")
            _, row = watch.sample(path)
        self.assertIsNone(watch.event_for(base, row))
        old = dict(base, unix=4, **dict.fromkeys(values, 0))
        self.assertEqual(watch.event_for(old, row)["changes"], values)
        self.assertEqual(watch.changes(row, dict(row, repair_cancelled=0)), {"baseline": True})

    def test_older_status_can_omit_new_fields(self):
        old = {"role": "client", "unix": 4, "carrier_resumes": 3}
        self.assertEqual(
            watch.changes(old, dict(old, unix=5, standby_opened=1, carrier_resumes=4)),
            {"carrier_resumes": 1},
        )

    def test_gaps_and_fallbacks_are_observable_without_a_delay_counter(self):
        row = {"role": "client", "unix": 5, "data_fallbacks": 0}
        self.assertIsNone(watch.event_for(row, dict(row, unix=8)))
        later = dict(row, unix=13)
        event = watch.event_for(row, later)
        self.assertEqual(event["sample_gap_s"], 8)
        self.assertEqual(event["changes"], {})
        switched = dict(later, data_fallbacks=3)
        event = watch.event_for(row, switched)
        self.assertEqual(event["changes"], {"data_fallbacks": 3})
        self.assertEqual(event["sample_gap_s"], 8)
        reset = watch.event_for(switched, dict(row, unix=21))
        self.assertNotIn("sample_gap_s", reset)
        self.assertEqual(reset["changes"], {"baseline": True})

    def test_new_delay_can_arrive_after_its_counter(self):
        row = {"role": "server", "unix": 5, "slow_first_replies": 1}
        delay = {"kind": "reply", "ms": 812, "unix_ms": 5100}
        later = dict(row, unix=6, last_delay=delay)
        self.assertEqual(watch.event_for(row, later)["last_delay"], delay)
        self.assertIsNone(watch.event_for(later, dict(later, unix=7)))
        self.assertNotIn("last_delay", watch.event_for(None, later))
