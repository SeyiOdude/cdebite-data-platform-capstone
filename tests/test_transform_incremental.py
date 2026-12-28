"""No AWS calls. Exercise the actual planning/control functions using stdlib unittest."""
import importlib.util
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

MODULE=Path(__file__).resolve().parents[1]/"src/cdebite/warehouse/transform_incremental.py"
spec=importlib.util.spec_from_file_location("transform_incremental_fixture",MODULE)
m=importlib.util.module_from_spec(spec)
spec.loader.exec_module(m)


def rows():
    return [(d,mode,"bucket",f"raw/{d}/initial.parquet","abc",123,"2026-10-01","loadid","2026-12-23")
            for d,(_,mode) in m.SOURCES.items()]


def checkpoint(fp, code):
    return {(layer,d):(fp[d],code,"12345678-1234-1234-1234-123456789012") for layer in m.LAYERS for d in m.SOURCES}


class PlanningTests(unittest.TestCase):
    def test_order_invariance_and_noop(self):
        fp=m.registry_fingerprints(rows())
        self.assertEqual(fp,m.registry_fingerprints(reversed(rows())))
        code=m.fingerprint("code")
        self.assertEqual(m.plan(fp,checkpoint(fp,code),code)["reason"],"unchanged")

    def test_late_file_detected_without_event_time(self):
        base=m.registry_fingerprints(rows()); new=rows()
        new.append(("app_events","incremental","bucket","raw/app_events/2026-10-01/late.parquet","xyz",5,"2026-12-24","later","2026-12-25"))
        code=m.fingerprint("code")
        p=m.plan(m.registry_fingerprints(new),checkpoint(base,code),code)
        self.assertEqual(p["selectors"],["source:telemetry.app_events+"])

    def test_snapshot_change(self):
        base=m.registry_fingerprints(rows())
        new=[r for r in rows() if r[0]!="support_refunds_disputes"]
        new.append(("support_refunds_disputes","snapshot","bucket","new.parquet","new",20,"2026-12-25","replace","2026-12-25"))
        code=m.fingerprint("code")
        self.assertEqual(m.plan(m.registry_fingerprints(new),checkpoint(base,code),code)["datasets"],["support_refunds_disputes"])

    def test_empty_and_code_change(self):
        fp=m.registry_fingerprints(rows())
        code=m.fingerprint("code")
        self.assertTrue(m.plan(fp,{},code)["full_graph"])
        self.assertTrue(m.plan(fp,checkpoint(fp,code),m.fingerprint("changed"))["full_graph"])

    def test_incomplete_layer(self):
        fp=m.registry_fingerprints(rows()); code=m.fingerprint("code"); state=checkpoint(fp,code)
        state.pop(("marts","orders"))
        self.assertTrue(m.plan(fp,state,code)["full_graph"])

    def test_registry_validation(self):
        with self.assertRaises(ValueError):m.registry_fingerprints(rows()+[rows()[0]])
        with self.assertRaises(ValueError):m.registry_fingerprints(rows()[1:])

    def test_warning_policy(self):
        with TemporaryDirectory() as d:
            path=Path(d)/"run_results.json"
            good=[{"unique_id":"model.cdebite.a","status":"success"},
                  {"unique_id":next(iter(m.EXPECTED_WARNINGS)),"status":"warn"}]
            path.write_text(json.dumps({"results":good}))
            self.assertEqual(m.validated_results(path),2)
            path.write_text(json.dumps({"results":good+[{"unique_id":"test.cdebite.unknown","status":"warn"}]}))
            with self.assertRaises(RuntimeError):m.validated_results(path)
            path.write_text(json.dumps({"results":[{"unique_id":"model.cdebite.a","status":"error"}]}))
            with self.assertRaises(RuntimeError):m.validated_results(path)

    def test_atomic_checkpoint_guard(self):
        class Fake:
            def submit(self,client,statements):
                self.statements=statements
                return "statement"
            def wait_for_statement(self,client,sid,timeout):pass
        api=Fake(); fp=m.registry_fingerprints(rows()); code=m.fingerprint("code")
        m.commit_checkpoint(None,api,fp,code,"12345678-1234-1234-1234-123456789012",checkpoint(fp,code))
        self.assertEqual(len(api.statements),5)
        self.assertIn("LOCK TABLE",api.statements[0])
        self.assertIn("COUNT(*)=36",api.statements[2])

if __name__=="__main__":
    unittest.main()
