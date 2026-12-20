"""Regression checks for release archives. No Rust toolchain required."""
from pathlib import Path
import runpy
import struct
import tempfile
import unittest
from unittest.mock import Mock, patch

release = runpy.run_path(str(Path(__file__).resolve().parents[1] / "scripts/package.py"))


def executable(machine=62):
    data = bytearray(2048)
    struct.pack_into("<7s", data, 0, b"\x7fELF\x02\x01\x01")
    struct.pack_into("<HHIQQQ", data, 16, 3, machine, 1, 0x4100, 64, 1984)
    struct.pack_into("<HHHHH", data, 52, 64, 56, 1, 64, 1)
    struct.pack_into("<IIQQQQQQ", data, 64, 1, 5, 0, 0x4000, 0, 1984, 4096, 4096)
    return data


class BinaryTests(unittest.TestCase):
    def test_valid(self):
        for arch, machine in release["MACHINES"].items():
            release["validate"](executable(machine), arch)

    def test_truncation(self):
        for length in (0, 63, 119, 1024, 1983, 2047):
            with self.subTest(length=length), self.assertRaises(ValueError):
                release["validate"](executable()[:length], "x86_64")

    def test_invalid_load_or_entry(self):
        for offset, fmt, value in [(18, "H", 183), (64, "I", 3), (68, "I", 4),
                                   (104, "Q", 100), (24, "Q", 0x4800)]:
            data = executable()
            struct.pack_into("<" + fmt, data, offset, value)
            with self.subTest(offset=offset), self.assertRaises(ValueError):
                release["validate"](data, "x86_64")

    def test_shared_library_dependency(self):
        data = executable()
        struct.pack_into("<H", data, 56, 2)
        struct.pack_into("<IIQQQQQQ", data, 120, 2, 4, 512, 0x4200, 0, 32, 32, 8)
        struct.pack_into("<QQ", data, 512, 1, 42)
        with self.assertRaises(ValueError):
            release["validate"](data, "x86_64")


class PublicationTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.dest = Path(directory.name)
        self.package = release["package"]
        # Use the actual committed archive but allow the suite to run before commit.
        git = release["git"]

        def read_git(*args):
            if args[0] != "diff":
                return git(*args)

        overrides = patch.dict(self.package.__globals__, git=read_git)
        overrides.start()
        self.addCleanup(overrides.stop)

    def test_mixed_sources(self):
        self.package("x86_64", executable(), self.dest)
        self.package("aarch64", executable(183), self.dest)
        source = self.dest / "WSSMux-source.zip"
        source.write_bytes(b"other revision")
        with self.assertRaisesRegex(ValueError, "new destination"):
            self.package("aarch64", executable(183), self.dest)
        self.assertEqual(source.read_bytes(), b"other revision")

    def test_mixed_binary_revisions(self):
        self.package("x86_64", executable(), self.dest)
        git = self.package.__globals__["git"]

        def changed_head(*args):
            return b"0" * 40 if args[0] == "rev-parse" else git(args[0], *[
                "HEAD" if arg == "0" * 40 else arg for arg in args[1:]])

        with patch.dict(self.package.__globals__, git=changed_head):
            with self.assertRaisesRegex(ValueError, "binary revision"):
                self.package("aarch64", executable(183), self.dest)

    def test_failed_write_preserves_existing_files(self):
        source = self.dest / "WSSMux-source.zip"
        source.write_bytes(b"previous source")
        with patch.dict(self.package.__globals__, checksum=Mock(side_effect=OSError)):
            with self.assertRaises(OSError):
                self.package("x86_64", executable(), self.dest)
        self.assertEqual(list(self.dest.iterdir()), [source])
        self.assertEqual(source.read_bytes(), b"previous source")


if __name__ == "__main__":
    unittest.main()
