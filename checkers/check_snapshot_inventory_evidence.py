"""Offline checks using artificial log fragments. No AWS calls."""
import importlib.util
import json
from pathlib import Path
from types import SimpleNamespace
from datetime import datetime, timezone
import tempfile
import unittest

spec = importlib.util.spec_from_file_location(
    "prepare", Path(__file__).resolve().parents[1] / "airflow/scripts/prepare_snapshot_inventories.py")
mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)
PREFIX = "raw/supabase/cde_capstone_project/couriers/"
KEY = PREFIX + "new.parquet"

def attempt(idx, key, status="completed", rows=150, job=20, stream="couriers"):
    summary = {"status": status, "streamStats": [
        {"streamName": stream, "stats": {"recordsEmitted": rows, "recordsCommitted": rows}}
    ]}
    return f"""Starting replication worker. job id: {job} attempt: {idx}
Loaded part 1 (isFinal=true) completes {key}, finishing
Destination completed successfully and all streams were complete.
Sync summary: {json.dumps(summary)}
Failures: [ ]
----- END REPLICATION -----
"""

class EvidenceTest(unittest.TestCase):
    def test_only_final_attempt(self):
        self.assertEqual(mod.parse_snapshot_log(attempt(0, PREFIX+"old.parquet","failed") +
                                              attempt(1, KEY),20,"couriers",PREFIX),
                         (1, [KEY], 150))
    def test_failed_final(self):
        with self.assertRaises(ValueError):
            mod.parse_snapshot_log(attempt(0, KEY, "failed"),20,"couriers",PREFIX)
    def test_mismatch_job(self):
        with self.assertRaises(ValueError):
            mod.parse_snapshot_log(attempt(0, KEY, job=21),20,"couriers",PREFIX)
    def test_missing_output(self):
        with self.assertRaises(ValueError):
            mod.parse_snapshot_log(attempt(0, "raw/other/new.parquet"),20,"couriers",PREFIX)
    def test_zero_rows(self):
        with self.assertRaises(ValueError):
            mod.parse_snapshot_log(attempt(0, KEY, rows=0),20,"couriers",PREFIX)
    def test_inconsistent_rows(self):
        text = attempt(0,KEY).replace('"recordsCommitted": 150','"recordsCommitted": 149')
        with self.assertRaises(ValueError):
            mod.parse_snapshot_log(text,20,"couriers",PREFIX)
    def test_google_sheet(self):
        prefix = "raw/google_sheets/support_refunds_disputes/Sheet1/"
        self.assertEqual(mod.parse_snapshot_log(attempt(0,prefix+"new.parquet",stream="Sheet1"),20,"Sheet1",prefix),
                         (0,[prefix+"new.parquet"],150))
    def test_exact_membership(self):
        f = SimpleNamespace(key=KEY,etag="test",size=10,last_modified=datetime.now(timezone.utc))
        doc = mod.build_inventory("couriers",20,2,[KEY],150,{KEY:f})
        self.assertEqual(doc["source_run_id"],"airbyte-job-20-attempt-3")
        self.assertEqual(doc["expected_rows"],150)
        for bad in [{}, {KEY:f,PREFIX+"old.parquet":f}]:
            with self.assertRaises(ValueError):
                mod.build_inventory("couriers",20,2,[KEY],150,bad)
    def test_receipts(self):
        with tempfile.TemporaryDirectory() as directory:
            p = Path(directory)
            values = {"submitted":{"run_id":"run","connection_id":"id","state":"submission_attempted"},
                      "job":{"job_id":20,"connection_id":"id"},
                      "success":{"job_id":20,"status":"succeeded"}}
            for name, val in values.items():
                (p/f"supabase.{name}.json").write_text(json.dumps(val))
            self.assertEqual(mod.read_success(p,"supabase","id","run"),20)
            with self.assertRaises(ValueError):
                mod.read_success(p,"supabase","id","wrong")
    def test_missing_terminal_status(self):
        with self.assertRaises(ValueError):
            mod.parse_snapshot_log(attempt(0,KEY).replace("Failures: [ ]","Failures: [broken]"),20,"couriers",PREFIX)

if __name__ == "__main__":
    unittest.main(verbosity=2)
