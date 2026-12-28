"""Offline check of phase-one orchestration semantics; no imports from AWS."""
import importlib.util
from pathlib import Path
import sys
import types
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]

# Load the source without a real Airflow installation. Decorators are replaced
# with stubs so this validates construction and plain helper logic, not Airflow.
class Node:
    def __init__(self, name):
        self.name = name
    def __rshift__(self, other):
        edges.append((self.name, other.name))
        return other

edges = []
settings = {}

def task(**kw):
    def decorate(fn):
        def wrapper(*args):
            return Node(fn.__name__)
        wrapper.override = lambda task_id: lambda *args: Node(task_id)
        return wrapper
    return decorate

def dag(**kw):
    settings.update(kw)
    def decorate(fn):
        return fn
    return decorate

class Param:
    def __init__(self, default, **kw):
        self.default = default

sdk = types.ModuleType("airflow.sdk")
sdk.dag, sdk.task, sdk.Param = dag, task, Param
sdk.get_current_context = lambda: {"params":{"apply":False}}
airflow = types.ModuleType("airflow")
airflow.sdk = sdk
path = ROOT/"airflow/dags/cdebite_warehouse.py"
spec = importlib.util.spec_from_file_location("warehouse_dag_under_test",path)
m = importlib.util.module_from_spec(spec)
with patch.dict(sys.modules, {"airflow":airflow,"airflow.sdk":sdk}):
    spec.loader.exec_module(m)

class TestPhaseOne(unittest.TestCase):
    def test_dag_is_manual_serial_and_plan_default(self):
        self.assertIsNone(settings["schedule"])
        self.assertEqual(settings["max_active_runs"],1)
        self.assertEqual(settings["max_active_tasks"],1)
        self.assertFalse(settings["catchup"])
        self.assertFalse(settings["params"]["apply"].default)

    def test_dag_dependency_order(self):
        expected=["check_connection","check_snapshots","plan_append",
                  *["load_"+n for n in m.APPEND_DATASETS],
                  "ensure_landing_reconciled","transform","verify_validated_state"]
        self.assertEqual(edges,list(zip(expected,expected[1:])))
        self.assertEqual(len(m.APPEND_DATASETS),7)

    def test_append_summary(self):
        m.assert_no_pending_append("log\nSUMMARY: skipped=31 new=0 loaded=0\n")
        for bad in ("SUMMARY: skipped=31 new=1 loaded=0","no summary"):
            with self.assertRaises(RuntimeError):
                m.assert_no_pending_append(bad)

    def test_noop_guard(self):
        m.assert_noop("NO-OP: registered data and transformation code unchanged.")
        with self.assertRaises(RuntimeError):
            m.assert_noop("PLAN ONLY: changes detected")

    def test_apply_is_explicit_boolean(self):
        self.assertFalse(m.apply_requested())
        with patch.object(m,"get_current_context",return_value={"params":{"apply":True}}):
            self.assertTrue(m.apply_requested())
        with patch.object(m,"get_current_context",return_value={"params":{"apply":"true"}}):
            with self.assertRaises(RuntimeError):
                m.apply_requested()

if __name__=="__main__":
    unittest.main()
