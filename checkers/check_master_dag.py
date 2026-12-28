"""Offline tests for master orchestration; never contact Airbyte, S3 or Redshift."""
import importlib.util
import json
from datetime import datetime, timezone
from pathlib import Path
import sys
import tempfile
import types
from dataclasses import dataclass
import unittest
from unittest.mock import Mock, patch, call

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT/"airflow/scripts"))
import master_control as control

# Model Airflow task dependencies and preserve undecorated task callables
# to exercise plan/apply behavior without installing/running Airflow.
edges = []
settings = {}
functions = {}

class Node:
    def __init__(self, name):
        self.name = name
    def __rshift__(self, other):
        edges.append((self.name, other.name))
        return other

def task(**kwargs):
    def decorate(fn):
        functions[fn.__name__] = fn
        def wrapper(*args):
            return Node(fn.__name__)
        wrapper.override = lambda task_id: lambda *args: Node(task_id)
        return wrapper
    return decorate

def dag(**kwargs):
    settings.update(kwargs)
    return lambda fn: fn

class Param:
    def __init__(self, default, **kwargs):
        self.default = default

sdk = types.ModuleType("airflow.sdk")
sdk.dag, sdk.task, sdk.Param = dag, task, Param
sdk.get_current_context = lambda: {"params":{"apply":False},"run_id":"run-test"}
airflow = types.ModuleType("airflow")
airflow.sdk = sdk
spec = importlib.util.spec_from_file_location("master_under_test", ROOT/"airflow/dags/cdebite_master.py")
master = importlib.util.module_from_spec(spec)
with patch.dict(sys.modules, {"airflow":airflow,"airflow.sdk":sdk}):
    spec.loader.exec_module(master)


class DAGTests(unittest.TestCase):
    def test_manual_serial_safe_defaults(self):
        self.assertIsNone(settings["schedule"])
        self.assertFalse(settings["params"]["apply"].default)
        self.assertEqual(settings["max_active_runs"],1)
        self.assertEqual(settings["max_active_tasks"],1)
        self.assertFalse(settings["catchup"])
        self.assertTrue(settings["is_paused_upon_creation"])
        self.assertEqual(settings["default_args"],{"retries":0})

    def test_complete_dependency_order(self):
        expected = ["check_connection","validate_connections","check_existing_landing",
                    "plan_telemetry","begin_live_run",*["sync_"+n for n in master.CONNECTIONS],
                    "prepare_snapshots","land_telemetry","plan_append",
                    *["refresh_"+n for n in master.SNAPSHOTS],
                    *["load_"+n for n in master.APPENDS],
                    "ensure_landing_reconciled","transform","verify_validated_state"]
        self.assertEqual(len(expected),28)
        self.assertEqual(edges,list(zip(expected,expected[1:])))

    def test_all_plan_tasks_cannot_write(self):
        def response(target,*args,**kwargs):
            if target.endswith(".snapshot"):
                return "SUMMARY: unchanged=5 review_required=0 refresh_ready=0 refreshed=0"
            return ""
        with patch.object(master,"run_project",side_effect=response) as run, \
                patch.object(master,"control") as guard:
            for name, fn in functions.items():
                if name=="sync_connection":
                    for connection in master.CONNECTIONS:
                        fn(connection)
                elif name=="refresh_snapshot":
                    for snapshot in master.SNAPSHOTS:
                        fn(snapshot)
                elif name=="load_append":
                    for append in master.APPENDS:
                        fn(append)
                else:
                    fn()
            guard.assert_not_called()
            self.assertTrue(run.call_count>0)
            for item in run.call_args_list:
                self.assertNotIn("--apply", item.args)
                self.assertNotIn("sync", item.args)
                self.assertNotEqual(item.args[0],"master_control.py")

    def test_live_apply_tasks_require_guard(self):
        with patch.object(master,"get_current_context",return_value={"params":{"apply":True},"run_id":"run-test"}), \
                patch.object(master,"run_project") as run, patch.object(master,"write_guard") as guard:
            functions["sync_connection"]("supabase")
            functions["land_telemetry"]()
            functions["load_append"]("orders")
            functions["transform"]()
            self.assertEqual(guard.call_count,4)
            self.assertTrue(all("--apply" in c.args for c in run.call_args_list))

    def test_write_guard_failure_prevents_submission(self):
        with patch.object(master,"get_current_context",return_value={"params":{"apply":True},"run_id":"run-test"}), \
                patch.object(master,"write_guard",side_effect=RuntimeError("guard blocked")), \
                patch.object(master,"run_project") as run:
            with self.assertRaises(RuntimeError):
                functions["sync_connection"]("supabase")
            run.assert_not_called()

    def test_snapshot_tasks_use_live_control(self):
        with patch.object(master,"get_current_context",return_value={"params":{"apply":True},"run_id":"run-test"}), \
                patch.object(master,"control") as ctl:
            functions["prepare_snapshots"]()
            functions["refresh_snapshot"]("couriers")
            self.assertEqual(ctl.call_args_list,[call("prepare"),call("refresh","--dataset","couriers")])

    def test_plan_mode_control_refuses(self):
        with patch.object(master,"run_project") as run:
            with self.assertRaises(RuntimeError):
                master.control("begin")
            run.assert_not_called()

    def test_nonboolean_refused(self):
        with patch.object(master,"get_current_context",return_value={"params":{"apply":"true"}}):
            with self.assertRaises(RuntimeError):
                master.apply_requested()

    def test_reconciliation_fail_closed(self):
        checks = [
            (master.assert_snapshot_reconciled,"SUMMARY: unchanged=5 review_required=0 refresh_ready=0 refreshed=0",
             "SUMMARY: unchanged=4 review_required=1 refresh_ready=0 refreshed=0"),
            (master.assert_append_reconciled,"SUMMARY: skipped=75 new=0 loaded=0",
             "SUMMARY: skipped=75 new=1 loaded=0"),
            (master.assert_telemetry_reconciled,"TELEMETRY PLAN ONLY: skipped=62 new=0 transferred=0",
             "TELEMETRY PLAN ONLY: skipped=62 new=1 transferred=0"),
            (master.assert_checkpoint,"NO-OP: registered data and transformation code unchanged.","PLAN ONLY")]
        for checker,good,bad in checks:
            checker(good)
            with self.assertRaises(RuntimeError):
                checker(bad)
            with self.assertRaises(RuntimeError):
                checker("")

    def test_final_guard_not_released_if_checkpoint_pending(self):
        outputs = {
            "cdebite.ingestion.telemetry_append":"TELEMETRY PLAN ONLY: skipped=62 new=0 transferred=0",
            "cdebite.warehouse.snapshot":"SUMMARY: unchanged=5 review_required=0 refresh_ready=0 refreshed=0",
            "cdebite.warehouse.incremental":"SUMMARY: skipped=75 new=0 loaded=0",
            "cdebite.warehouse.transform_incremental":"PLAN ONLY: changes pending.",
        }
        with patch.object(master,"get_current_context",return_value={"params":{"apply":True},"run_id":"run-test"}), \
                patch.object(master,"write_guard"), patch.object(master,"control") as ctl, \
                patch.object(master,"run_project",side_effect=lambda name,*a,**kw: outputs.get(name,"")):
            with self.assertRaises(RuntimeError):
                functions["verify_validated_state"]()
            ctl.assert_not_called()

    def test_final_guard_released_when_validated(self):
        outputs = {
            "cdebite.ingestion.telemetry_append":"TELEMETRY PLAN ONLY: skipped=62 new=0 transferred=0",
            "cdebite.warehouse.snapshot":"SUMMARY: unchanged=5 review_required=0 refresh_ready=0 refreshed=0",
            "cdebite.warehouse.incremental":"SUMMARY: skipped=75 new=0 loaded=0",
            "cdebite.warehouse.transform_incremental":"NO-OP: registered data and transformation code unchanged.",
        }
        with patch.object(master,"get_current_context",return_value={"params":{"apply":True},"run_id":"run-test"}), \
                patch.object(master,"write_guard"), patch.object(master,"control") as ctl, \
                patch.object(master,"run_project",side_effect=lambda name,*a,**kw: outputs.get(name,"")):
            functions["verify_validated_state"]()
            ctl.assert_called_once_with("finish")


class GuardTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.state = Path(self.temp.name)

    def test_exclusive_guard_and_completion(self):
        control.begin("run-A", self.state)
        control.require_active("run-A",self.state)
        with self.assertRaises(RuntimeError):
            control.begin("run-B",self.state)
        with self.assertRaises(RuntimeError):
            control.require_active("run-B",self.state)
        with self.assertRaises(RuntimeError):
            control.finish("run-B",self.state)
        self.assertTrue(control.active_path(self.state).exists())
        control.finish("run-A",self.state)
        self.assertFalse(control.active_path(self.state).exists())
        self.assertTrue((control.run_dir("run-A",self.state)/"completed.json").exists())
        with self.assertRaises(RuntimeError):
            control.begin("run-A",self.state)
        control.begin("run-B",self.state)
        control.require_active("run-B",self.state)

    def test_missing_guard_blocks(self):
        with self.assertRaises(RuntimeError):
            control.require_active("run-A",self.state)
        with self.assertRaises(RuntimeError):
            control.finish("run-A",self.state)

    def test_run_paths_hashed(self):
        self.assertEqual(control.run_dir("../../suspicious",self.state).parent,self.state/"runs")

    def test_second_begin_same_run_is_blocked(self):
        control.begin("run-A",self.state)
        with self.assertRaises(RuntimeError):
            control.begin("run-A",self.state)


@dataclass(frozen=True)
class FakeFile:
    key: str
    etag: str = "etag"
    size: int = 128
    last_modified: datetime = datetime(2026,12,27,tzinfo=timezone.utc)


class EvidenceTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.state = Path(self.temp.name)
        self.run_id = "run-live"
        control.begin(self.run_id,self.state)
        self.dir = control.run_dir(self.run_id,self.state)/"inventories"
        self.prefixes = control.logs.PREFIXES
        self.files = {p:{p+"new.parquet":FakeFile(p+"new.parquet")} for p in self.prefixes.values()}
        self.ids = {name:20+i for i,name in enumerate(control.evidence.CONNECTIONS)}
        self.connection_to_job = {
            connection:self.ids[name] for name,(connection,_,_) in control.evidence.CONNECTIONS.items()
        }
        def parse(text, job_id, stream, prefix):
            self.assertEqual(text,f"log {job_id}")
            return 0,[prefix+"new.parquet"],7
        def validate(document,dataset,current):
            if document["dataset"]!=dataset:
                raise ValueError("wrong dataset")
            result={}
            for row in document["files"]:
                entry=current[row["key"]]
                if row["etag"]!=entry.etag or row["size_bytes"]!=entry.size or row["last_modified"]!=entry.last_modified.isoformat():
                    raise ValueError("changed object")
                result[row["key"]]=entry
            return result,document["expected_rows"]
        self.snapshot = types.SimpleNamespace(DATASETS=self.prefixes, validate_inventory=validate,
                                             main=Mock(return_value=0))
        self.s3=types.SimpleNamespace(head_object=lambda **kw: self.files[self.prefix_for_key(kw["Key"])][kw["Key"]])
        self.incremental=types.SimpleNamespace(BUCKET="fake-bucket",
            list_files=lambda s3,prefix:self.files[prefix],s3_file=lambda key,obj,**kw:obj)
        self.run_sql=types.SimpleNamespace(EXPECTED_ACCOUNT="fake")
        patches = [
            patch.object(control,"target_s3",return_value=(self.s3,self.incremental,self.snapshot,self.run_sql)),
            patch.object(control.airbyte_api,"Client",return_value="client"),
            patch.object(control.airbyte_api,"read_credentials",return_value={}),
            patch.object(control.airbyte_api,"plan"),
            patch.object(control.airbyte_api,"check_connection",side_effect=lambda c,key:control.airbyte_api.CONNECTIONS[key][0]),
            patch.object(control.airbyte_api,"no_active_jobs"),
            patch.object(control.evidence,"read_success",side_effect=lambda d,connection,c,r:self.connection_to_job[connection]),
            patch.object(control.logs,"fetch_job_log",side_effect=lambda c,j,i:f"log {j}"),
            patch.object(control.evidence,"parse_snapshot_log",side_effect=parse),
        ]
        for mock in patches:
            mock.start()
            self.addCleanup(mock.stop)

    def prefix_for_key(self,key):
        return next(p for p in self.prefixes.values() if key.startswith(p))

    def test_prepare_all_and_identical_reuse(self):
        control.prepare(self.run_id,self.state)
        self.assertEqual(len(list(self.dir.glob("*.json"))),5)
        document=json.loads((self.dir/"couriers.json").read_text())
        self.assertEqual(document["source_run_id"],"airbyte-job-20-attempt-1")
        self.assertEqual(document["expected_rows"],7)
        self.assertEqual(document["files"][0]["key"],self.prefixes["couriers"]+"new.parquet")
        control.prepare(self.run_id,self.state)
        self.snapshot.main.assert_not_called()

    def test_prepare_mismatch_writes_no_partial_inventory(self):
        prefix=self.prefixes["support_refunds_disputes"]
        self.files[prefix][prefix+"unexpected.parquet"]=FakeFile(prefix+"unexpected.parquet")
        with self.assertRaises(ValueError):
            control.prepare(self.run_id,self.state)
        self.assertFalse(self.dir.exists())
        self.snapshot.main.assert_not_called()

    def test_prepared_inventory_may_not_be_overwritten(self):
        control.prepare(self.run_id,self.state)
        path=self.dir/"couriers.json"
        value=json.loads(path.read_text())
        value["expected_rows"]=9
        path.write_text(json.dumps(value))
        with self.assertRaises(RuntimeError):
            control.prepare(self.run_id,self.state)
        self.assertEqual(json.loads(path.read_text())["expected_rows"],9)

    def test_refresh_calls_existing_loader_only_after_checks(self):
        control.prepare(self.run_id,self.state)
        control.refresh(self.run_id,"couriers",self.state)
        self.snapshot.main.assert_called_once_with(
            ["--dataset","couriers","--inventory",str(self.dir/"couriers.json"),"--apply"])

    def test_refresh_extra_objects_fail_closed(self):
        control.prepare(self.run_id,self.state)
        prefix=self.prefixes["couriers"]
        self.files[prefix][prefix+"unexpected.parquet"]=FakeFile(prefix+"unexpected.parquet")
        with self.assertRaises(ValueError):
            control.refresh(self.run_id,"couriers",self.state)
        self.snapshot.main.assert_not_called()

    def test_refresh_changed_object_fails_closed(self):
        control.prepare(self.run_id,self.state)
        prefix=self.prefixes["couriers"]
        self.files[prefix][prefix+"new.parquet"]=FakeFile(prefix+"new.parquet",etag="changed")
        with self.assertRaises(ValueError):
            control.refresh(self.run_id,"couriers",self.state)
        self.snapshot.main.assert_not_called()

    def test_refresh_incomplete_inventory_blocks(self):
        control.prepare(self.run_id,self.state)
        (self.dir/"marketing_campaigns_promos.json").unlink()
        with self.assertRaises(RuntimeError):
            control.refresh(self.run_id,"couriers",self.state)
        self.snapshot.main.assert_not_called()

    def test_refresh_mismatched_evidence_blocks(self):
        control.prepare(self.run_id,self.state)
        value=json.loads((self.dir/"couriers.json").read_text())
        value["expected_rows"]=9
        (self.dir/"couriers.json").write_text(json.dumps(value))
        with self.assertRaises(ValueError):
            control.refresh(self.run_id,"couriers",self.state)
        self.snapshot.main.assert_not_called()

    def test_refresh_loader_failure_stays_blocked(self):
        control.prepare(self.run_id,self.state)
        self.snapshot.main.return_value=1
        with self.assertRaises(RuntimeError):
            control.refresh(self.run_id,"couriers",self.state)
        self.assertTrue(control.active_path(self.state).exists())

    def test_refresh_wrong_run_refused_before_cloud_calls(self):
        with self.assertRaises(RuntimeError):
            control.refresh("other-run","couriers",self.state)
        self.snapshot.main.assert_not_called()


if __name__ == "__main__":
    unittest.main(verbosity=2)
