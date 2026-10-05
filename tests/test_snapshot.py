import io
import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from zipfile import ZipFile

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from fetch_olist import download
from contracts import TABLES
from snapshot import fingerprints, inventory, publish, snapshot_id, write_latest


class SnapshotTests(unittest.TestCase):
    def test_content_fingerprint_and_replay_pointer(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            required = {"orders": "orders.csv"}
            optional = {"reviews": "reviews.csv"}
            with self.assertRaises(FileNotFoundError):
                inventory(root, required, optional)
            orders = root / "orders.csv"
            orders.write_bytes(b"id\no1\n")
            initial = snapshot_id(fingerprints(inventory(root, required, optional)))
            self.assertEqual(initial, snapshot_id(fingerprints({"orders": orders})))
            orders.write_bytes(b"id\no2\n")
            self.assertNotEqual(initial, snapshot_id(fingerprints({"orders": orders})))
            write_latest(root, initial)
            pointer = json.loads((root / "latest.json").read_text())
            self.assertEqual(pointer, {"snapshot_id": initial, "path": f"snapshots/{initial}"})

    def test_publish_uses_completed_snapshot_on_replay(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            first, replay, destination = (root / name for name in ("first", "replay", "ready"))
            first.mkdir()
            replay.mkdir()
            (first / "manifest.json").write_text("{}")
            (replay / "manifest.json").write_text('{"replay": true}')
            publish(first, destination)
            publish(replay, destination)
            self.assertEqual((destination / "manifest.json").read_text(), "{}")

    def test_download_extracts_expected_names_only_and_preserves_existing_files(self):
        archive = io.BytesIO()
        files = [table.filename for table in TABLES.values()]
        with ZipFile(archive, "w") as source:
            for filename in files:
                source.writestr(f"subfolder/{filename}", "header\nsource\n")
            source.writestr("../../unexpected.txt", "ignore")
        archive.seek(0)

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / files[0]).write_text("existing")
            with patch("fetch_olist.urlopen", return_value=archive):
                download(root)
            self.assertEqual({path.name for path in root.iterdir()}, set(files))
            self.assertEqual((root / files[0]).read_text(), "existing")


if __name__ == "__main__":
    unittest.main()
