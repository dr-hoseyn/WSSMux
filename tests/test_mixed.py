"""Local verification of the mixed-traffic measurement code."""
import asyncio
import csv
import json
from pathlib import Path
import tempfile
import unittest

import mixed


class MixedTests(unittest.IsolatedAsyncioTestCase):
    async def test_round_trip(self):
        async def handler(reader, writer):
            try:
                await mixed.serve(reader, writer)
            finally:
                writer.close()
                await writer.wait_closed()

        async with await asyncio.start_server(handler, "127.0.0.1", 0) as listener:
            address = listener.sockets[0].getsockname()
            result = await asyncio.wait_for(mixed.trial(address), 15)
        self.assertEqual(result["quiet"]["samples"], 16 * 7)
        self.assertGreaterEqual(result["busy"]["samples"], 7)
        self.assertEqual(result["download_bytes"], 2 * 1024 * 1024)

    async def test_invalid_download(self):
        for body in (b"partial", b"x" * len(mixed.PAYLOAD), mixed.PAYLOAD + b"x"):
            async def handler(reader, writer):
                try:
                    await reader.readexactly(1)
                    writer.write(body)
                    await writer.drain()
                finally:
                    writer.close()
                    await writer.wait_closed()

            async with await asyncio.start_server(handler, "127.0.0.1", 0) as listener:
                link = await asyncio.open_connection(*listener.sockets[0].getsockname())
                try:
                    with self.assertRaises((RuntimeError, asyncio.IncompleteReadError)):
                        await asyncio.wait_for(mixed.download(link), 5)
                finally:
                    link[1].close()
                    await link[1].wait_closed()

    def test_summary(self):
        self.assertEqual(mixed.summary([204, 200, 1, 200]),
                         dict(samples=4, median_ms=200, p95_ms=204, over_200_ms=1))
        with self.assertRaises(RuntimeError):
            mixed.summary([])


class ExportTests(unittest.TestCase):
    def serial(self):
        rows = []
        for i, pool in enumerate((1, 4, 4, 1)):
            data = dict(trial=i, pool=pool, mixed_s=5, solo_s=4, download_bytes=len(mixed.PAYLOAD),
                        quiet=mixed.summary([45] * 112), busy=mixed.summary([235] * 14))
            rows.append("LOSS_RESULT " + json.dumps(data))
        return "\n".join(["private guest boot data", *rows, "LOSS_COMPLETE", "TEST_RESULT=0"])

    def test_numeric_csv_only(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "mixed.csv"
            mixed.export(self.serial(), out)
            self.assertNotIn("private", out.read_text())
            rows = list(csv.DictReader(out.read_text().splitlines()))
            self.assertEqual(len(rows), 4)
            self.assertEqual(rows[1]["busy_over_200_ms"], "14")
            with self.assertRaises(FileExistsError):
                mixed.export(self.serial(), out)

    def test_eight_session_order(self):
        serial = self.serial().replace('"pool": 4', '"pool": 8').replace('"pool": 1', '"pool": 4')
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "mixed.csv"
            mixed.export(serial, out, wide=True)
            rows = list(csv.DictReader(out.read_text().splitlines()))
            self.assertEqual([row["pool"] for row in rows], ["4", "8", "8", "4"])
            self.assertTrue(all(row["session_cap"] == "8" for row in rows))

    def test_invalid_export_creates_no_file(self):
        serial = self.serial()
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "mixed.csv"
            for bad in (serial.replace("TEST_RESULT=0", "TEST_RESULT=1"),
                        serial.replace("235", "NaN"),
                        serial.replace("112", "111"), serial.replace('"pool": 4', '"pool": 1')):
                with self.assertRaises(ValueError):
                    mixed.export(bad, out)
                self.assertFalse(out.exists())


if __name__ == "__main__":
    unittest.main()
