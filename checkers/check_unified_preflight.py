"""Offline checks for the log API adapter and immutable telemetry guard."""
import importlib.util
import io
import json
import tempfile
from datetime import datetime, timezone
from pathlib import Path
import sys
from types import ModuleType, SimpleNamespace
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "airflow/scripts"))
import probe_airbyte_log_api as logs

# Stub AWS/project imports so these checks do not contact AWS.
fake_boto = ModuleType("boto3")
existing = SimpleNamespace(
    SOURCE_BUCKET="source", TARGET_BUCKET="target", DATASETS=("app_events","driver_gps_pings"),
    SOURCE_ROOT="cdebite/", TARGET_ROOT="raw/telemetry/", MAX_FILE_SIZE=1024)
ingestion = ModuleType("cdebite.ingestion")
ingestion.telemetry = existing
spec = importlib.util.spec_from_file_location("telemetry_append", ROOT/"src/cdebite/ingestion/telemetry_append.py")
telemetry = importlib.util.module_from_spec(spec)
with patch.dict(sys.modules, {"boto3":fake_boto, "cdebite":ModuleType("cdebite"), "cdebite.ingestion":ingestion}):
    spec.loader.exec_module(telemetry)

START = "Starting replication worker. job id: 20 attempt: 0"
FINAL_START = "Starting replication worker. job id: 20 attempt: 2"
PREFIX = logs.PREFIXES["couriers"]
KEY = PREFIX + "new.parquet"

def job(log_lines):
    return {"job":{"id":20,"status":"succeeded"},
            "attempts":[{"attempt":{"id":0,"status":"succeeded"},
                         "logs":{"logLines":log_lines}}]}

def structured_job(messages):
    return {"job":{"id":20,"status":"succeeded"},
            "attempts":[
                {"attempt":{"id":0,"status":"failed"}, "logs":{}},
                {"attempt":{"id":1,"status":"failed"}, "logs":{}},
                {"attempt":{"id":2,"status":"succeeded"},
                 "logs":{"logLines":[], "version":"1",
                         "events":[{"timestamp":i,"message":message,
                                    "level":"INFO","logSource":"worker","caller":{}}
                                   for i,message in enumerate(messages)]}}
            ]}

def successful_messages():
    summary = {"status":"completed", "streamStats":[
        {"streamName":"couriers","stats":{"recordsEmitted":150,"recordsCommitted":150}}]}
    return [FINAL_START,
            f"Loaded part 1 (isFinal=true) completes {KEY},",
            "Destination completed successfully and all streams were complete.",
            "Sync summary: " + json.dumps(summary, indent=2),
            "Failures: []", "END REPLICATION"]

class LogTests(unittest.TestCase):
    def test_log_lines(self):
        self.assertEqual(logs.extract_log(job([START,"line two"]),20),
                         START+"\nline two")
    def test_wrong_job(self):
        with self.assertRaises(ValueError):
            logs.extract_log(job([START]),21)
    def test_missing_logs(self):
        with self.assertRaises(ValueError):
            logs.extract_log({"job":{"id":20,"status":"succeeded"},"attempts":[{}]},20)
    def test_non_success(self):
        data = job([START])
        data["job"]["status"] = "failed"
        with self.assertRaises(ValueError):
            logs.extract_log(data,20)
    def test_structured_final_attempt(self):
        messages = successful_messages()
        text = logs.extract_log(structured_job(messages),20)
        self.assertEqual(text, "\n".join(messages))
        self.assertEqual(logs.evidence.parse_snapshot_log(text,20,"couriers",PREFIX),
                         (2,[KEY],150))
    def test_missing_start_refuses(self):
        with self.assertRaisesRegex(ValueError,"start marker"):
            logs.extract_log(structured_job(successful_messages()[1:]),20)
    def test_previous_attempt_refuses(self):
        with self.assertRaisesRegex(ValueError,"start marker"):
            logs.extract_log(structured_job([START]+successful_messages()[1:]),20)
    def test_duplicate_start_refuses(self):
        with self.assertRaisesRegex(ValueError,"start marker"):
            logs.extract_log(structured_job([FINAL_START]+successful_messages()),20)
    def test_failed_final_attempt_refuses(self):
        data = structured_job(successful_messages())
        data["attempts"][-1]["attempt"]["status"] = "failed"
        with self.assertRaisesRegex(ValueError,"not successful"):
            logs.extract_log(data,20)
    def test_id_mismatch_refuses(self):
        data = structured_job(successful_messages())
        data["attempts"][-1]["attempt"]["id"] = 1
        with self.assertRaisesRegex(ValueError,"list position"):
            logs.extract_log(data,20)
    def test_malformed_event_refuses(self):
        data = structured_job(successful_messages())
        data["attempts"][-1]["logs"]["events"][1] = {"message":None}
        with self.assertRaisesRegex(ValueError,"structured log events"):
            logs.extract_log(data,20)
    def test_missing_terminal_evidence_refuses(self):
        text = logs.extract_log(structured_job(successful_messages()[:-1]),20)
        with self.assertRaisesRegex(ValueError,"not conclusively successful"):
            logs.evidence.parse_snapshot_log(text,20,"couriers",PREFIX)

class InventoryTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name)/"couriers.json"
        self.document = {"dataset":"couriers","source_run_id":"airbyte-job-20-attempt-3",
                         "expected_rows":150,"files":[{"key":KEY}]}
    def compare(self):
        self.path.write_text(json.dumps(self.document))
        logs.compare_inventory(self.path,"couriers",20,2,[KEY],150)
    def test_exact_match(self):
        self.compare()
    def test_different_key_refuses(self):
        self.document["files"][0]["key"] = PREFIX + "different.parquet"
        with self.assertRaises(ValueError):
            self.compare()
    def test_different_row_count_refuses(self):
        self.document["expected_rows"] = 149
        with self.assertRaises(ValueError):
            self.compare()
    def test_wrong_attempt_refuses(self):
        self.document["source_run_id"] = "airbyte-job-20-attempt-2"
        with self.assertRaises(ValueError):
            self.compare()
    def test_duplicate_keys_refuse(self):
        self.document["files"].append({"key":KEY})
        with self.assertRaises(ValueError):
            self.compare()

NOW = datetime(2026,12,27,tzinfo=timezone.utc)
def obj(key, tag='"original"', size=4):
    return {"Key":key,"ETag":tag,"Size":size,"LastModified":NOW}
def head(source, target):
    return {"ETag":target["ETag"], "ContentLength":target["Size"],
            "LastModified":target["LastModified"], "Metadata":telemetry.fingerprint(source)}

class FakeS3:
    def __init__(self, objects, heads=None):
        self.objects=objects
        self.heads=heads or {}
        self.created=[]
    def get_paginator(self, name):
        return self
    def paginate(self, **kw):
        return [{"Contents":[item for key,item in self.objects.items() if key.startswith(kw["Prefix"])]}]
    def head_object(self, **kw):
        return self.heads[kw["Key"]]
    def get_object(self, **kw):
        item=self.objects[kw["Key"]]
        assert kw["IfMatch"]==item["ETag"]
        return {**item,"ContentLength":item["Size"],"Body":io.BytesIO(b"data")}
    def put_object(self, **kw):
        self.created.append(kw)

class TelemetryTests(unittest.TestCase):
    def setUp(self):
        sources, targets, heads = {}, {}, {}
        for name in existing.DATASETS:
            left=obj(f"cdebite/{name}/old.parquet")
            right=obj(f"raw/telemetry/{name}/old.parquet", '"target"')
            sources[left["Key"]]=left
            targets[right["Key"]]=right
            heads[right["Key"]]=head(left,right)
        self.source=FakeS3(sources)
        self.target=FakeS3(targets,heads)
    def test_noop(self):
        self.assertEqual(telemetry.plan(self.source,self.target),([],2))
    def test_new_object_uses_conditional_create(self):
        entry=obj("cdebite/app_events/new.parquet")
        self.source.objects[entry["Key"]]=entry
        pending,skipped=telemetry.plan(self.source,self.target)
        self.assertEqual(skipped,2)
        self.assertEqual(len(pending),1)
        telemetry.copy_new(self.source,self.target,*pending[0])
        self.assertEqual(self.target.created[0]["IfNoneMatch"],"*")
        self.assertEqual(self.target.created[0]["ExpectedBucketOwner"],telemetry.TARGET_ACCOUNT)
    def test_changed_source_refuses(self):
        self.source.objects["cdebite/app_events/old.parquet"]["ETag"]='"changed"'
        with self.assertRaisesRegex(RuntimeError,"Immutable telemetry conflict"):
            telemetry.plan(self.source,self.target)
        self.assertEqual(self.target.created,[])
    def test_missing_source_refuses(self):
        self.source.objects["cdebite/app_events/new.parquet"]=obj("cdebite/app_events/new.parquet")
        del self.source.objects["cdebite/app_events/old.parquet"]
        with self.assertRaisesRegex(RuntimeError,"missing previously landed"):
            telemetry.plan(self.source,self.target)
    def test_source_changed_after_plan_refuses(self):
        entry=obj("cdebite/app_events/new.parquet")
        self.source.objects[entry["Key"]]=dict(entry)
        self.source.objects[entry["Key"]]["ETag"]='"changed"'
        with self.assertRaises(AssertionError):
            telemetry.copy_new(self.source,self.target,entry,"raw/telemetry/app_events/new.parquet")
        self.assertEqual(self.target.created,[])

if __name__=="__main__":
    unittest.main(verbosity=2)
