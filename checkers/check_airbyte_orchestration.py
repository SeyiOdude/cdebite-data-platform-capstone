"""Offline checks: no access to Airbyte, AWS, production data or secrets."""
import copy
import importlib.util
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("airbyte_api", ROOT / "airflow/scripts/airbyte_api.py")
api = importlib.util.module_from_spec(spec)
spec.loader.exec_module(api)

class FakeClient:
    def __init__(self):
        self.connections = {}
        self.jobs = []
        self.statuses = ["running", "succeeded"]
        self.posts = []
        self.connection_id = None
        self.submit_error = False
        for key, (identifier, name, modes) in api.CONNECTIONS.items():
            self.connections[identifier] = {
                "connectionId": identifier, "name": name, "status": "active",
                "schedule": {"scheduleType": "manual"},
                "configurations": {"streams": [
                    {"name": stream, "syncMode": mode} for stream, mode in modes.items()
                ]}
            }

    def get(self, path):
        if path.startswith("/connections/"):
            return copy.deepcopy(self.connections[path.split("/")[-1]])
        if path.startswith("/jobs?"):
            return {"data": self.jobs}
        if path == "/jobs/41":
            return {"jobId": 41, "status": self.statuses.pop(0), "connectionId": self.connection_id}
        raise AssertionError(path)

    def post(self, path, payload):
        self.posts.append((path, payload))
        if self.submit_error:
            raise api.Stop("ambiguous failure")
        self.connection_id = payload["connectionId"]
        return {"jobId": 41}

class TestOrchestration(unittest.TestCase):
    def setUp(self):
        self.fake = FakeClient()
        self.temp = tempfile.TemporaryDirectory()
        self.state = Path(self.temp.name)
        self.supabase = api.CONNECTIONS["supabase"][0]
        self.output = patch("builtins.print")
        self.output.start()

    def tearDown(self):
        self.output.stop()
        self.temp.cleanup()

    def sync(self):
        api.sync(self.fake, "supabase", "run-1", timeout=10, poll=0, state=self.state)

    def test_read_only_all_five(self):
        api.plan(self.fake)
        self.assertEqual(self.fake.posts, [])

    def test_stream_mode_mismatch(self):
        self.fake.connections[self.supabase]["configurations"]["streams"][0]["syncMode"] = "full_refresh_overwrite"
        with self.assertRaises(api.Stop):
            api.plan(self.fake)
        self.assertEqual(self.fake.posts, [])

    def test_schedule_mismatch(self):
        self.fake.connections[self.supabase]["schedule"]["scheduleType"] = "cron"
        with self.assertRaises(api.Stop):
            self.sync()
        self.assertEqual(self.fake.posts, [])

    def test_queued_blocks(self):
        self.fake.jobs = [{"jobId": 40, "status": "queued"}]
        with self.assertRaises(api.Stop):
            self.sync()
        self.assertEqual(self.fake.posts, [])

    def test_running_blocks(self):
        self.fake.jobs = [{"jobId": 40, "status": "running"}]
        with self.assertRaises(api.Stop):
            self.sync()
        self.assertEqual(self.fake.posts, [])

    def test_success_and_no_resubmission(self):
        self.sync()
        self.assertEqual(len(self.fake.posts), 1)
        self.assertEqual(self.fake.posts[0][1], {"connectionId": self.supabase, "jobType": "sync"})
        self.assertEqual(len(list(self.state.rglob("*.success.json"))), 1)
        with self.assertRaises(api.Stop):
            self.sync()
        self.assertEqual(len(self.fake.posts), 1)

    def test_failed_job_no_success_receipt(self):
        self.fake.statuses = ["failed"]
        with self.assertRaises(api.Stop):
            self.sync()
        self.assertEqual(len(list(self.state.rglob("*.success.json"))), 0)

    def test_ambiguous_submission_cannot_retry(self):
        self.fake.submit_error = True
        with self.assertRaises(api.Stop):
            self.sync()
        self.fake.submit_error = False
        with self.assertRaises(api.Stop):
            self.sync()
        self.assertEqual(len(self.fake.posts), 1)

    def test_unexpected_job_status_fails(self):
        self.fake.statuses = ["unrecognized"]
        with self.assertRaises(api.Stop):
            self.sync()

    def test_missing_stream_configuration(self):
        self.fake.connections[self.supabase].pop("configurations")
        with self.assertRaises(api.Stop):
            self.sync()
        self.assertEqual(self.fake.posts, [])

    def test_token_renewal_before_expiry(self):
        client = api.Client({"client_id": "dummy", "client_secret": "dummy"})
        with patch.object(client, "request", return_value={"access_token": "dummy", "expires_in": 120}) as request:
            client.ensure_token()
            client.ensure_token()
            self.assertEqual(request.call_count, 1)
            client.expiry = 0
            client.ensure_token()
            self.assertEqual(request.call_count, 2)

    def test_receipt_mode(self):
        path = self.state / "receipt.json"
        api.write_new(path, {"nothing": "sensitive"})
        self.assertEqual(path.stat().st_mode & 0o777, 0o600)
        with self.assertRaises(FileExistsError):
            api.write_new(path, {})

if __name__ == "__main__":
    unittest.main(verbosity=2)
