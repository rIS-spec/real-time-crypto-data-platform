"""Offline tests for the exact script that seeds the Docker volume."""
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest

from scripts.migrate_spark_checkpoint import COPY


class MigrationTests(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.src = Path(tmp.name) / "backup"
        self.dst = Path(tmp.name) / "volume"
        self.dst.mkdir()
        for name in ("metadata", ".metadata.crc", "sources/0/0", "commits/1", "offsets/1"):
            file = self.src / name
            file.parent.mkdir(exist_ok=True, parents=True)
            file.write_text(name)

    def copy_checkpoint(self):
        return subprocess.run([sys.executable, "-c", COPY, str(self.src), str(self.dst)],
                              capture_output=True, text=True)

    def test_round_trip_and_repeat(self):
        for _ in range(2):
            result = self.copy_checkpoint()
            self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual((self.dst / "crypto/.metadata.crc").read_text(), ".metadata.crc")

    def test_incomplete_source(self):
        (self.src / "offsets/1").unlink()
        self.assertNotEqual(self.copy_checkpoint().returncode, 0)
        self.assertFalse((self.dst / "crypto").exists())

    def test_preserve_existing_volume(self):
        (self.dst / "crypto").mkdir()
        old = self.dst / "crypto/metadata"
        old.write_text("different")
        self.assertNotEqual(self.copy_checkpoint().returncode, 0)
        self.assertEqual(old.read_text(), "different")
