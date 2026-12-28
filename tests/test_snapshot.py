"""Offline checks for complete snapshot approval and atomic refresh ordering."""
import json
import unittest

import sqlparse
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import Mock, patch

from cdebite.warehouse import snapshot as loader
from cdebite.warehouse import incremental as common

NOW = datetime(2026, 12, 23, 12, tzinfo=timezone.utc)


def file(name, etag="abc", dataset="couriers"):
    return common.File(loader.DATASETS[dataset] + name + ".parquet", etag, 1024, NOW)


def membership(*files):
    return {f.key: f for f in files}


def inventory(*files, rows=155, dataset="couriers"):
    return {"dataset": dataset, "source_run_id": "successful-test-sync",
            "expected_rows": rows, "files": [
                {"key": f.key, "etag": f.etag, "size_bytes": f.size,
                 "last_modified": f.last_modified.isoformat()}
                for f in files]}


class SnapshotTests(unittest.TestCase):
    def test_unchanged_snapshot_is_noop(self):
        old = membership(file("old"))
        self.assertEqual(loader.plan_status(old, old), "UNCHANGED")

    def test_new_or_missing_file_needs_review(self):
        old, new = file("old"), file("new")
        for current in (membership(old, new), membership(new), {}):
            self.assertEqual(loader.plan_status(current, membership(old)), "REVIEW_REQUIRED")

    def test_empty_baseline_refuses_refresh(self):
        with self.assertRaises(RuntimeError):
            loader.plan_status(membership(file("new")), {})

    def test_approval_selects_only_complete_named_files(self):
        old, one, two = file("old"), file("part1"), file("part2")
        approved, rows = loader.validate_inventory(inventory(one, two), "couriers",
                                                   membership(old, one, two))
        self.assertEqual(approved, membership(one, two))
        self.assertEqual(rows, 155)
        self.assertEqual(loader.plan_status(membership(old, one, two), membership(old), approved),
                         "REFRESH_READY")

    def test_approved_metadata_must_match(self):
        new = file("new")
        with self.assertRaises(ValueError):
            loader.validate_inventory(inventory(new), "couriers", membership(file("new", "changed")))

    def test_reject_empty_rows_duplicate_files_and_other_prefix(self):
        new = file("new")
        other = file("new", dataset="support_refunds_disputes")
        for document in (inventory(new, rows=0), inventory(new, new), inventory(other)):
            with self.assertRaises(ValueError):
                loader.validate_inventory(document, "couriers", membership(new, other))

    def test_refresh_transaction_order(self):
        old, new = file("old"), file("new")
        sql = loader.refresh_sql("couriers", membership(old), membership(new), 155,
                                 "s3://example/manifest.json", "load-id", NOW)
        self.assertEqual(len(sql), 10)
        self.assertIn("LOCK TABLE control.loaded_files", sql[0])
        self.assertIn(old.key, sql[2])
        self.assertIn("CREATE TEMP TABLE cdebite_snapshot_stage (LIKE raw_data.couriers)", sql[3])
        self.assertIn("COPY cdebite_snapshot_stage", sql[4])
        self.assertIn("MANIFEST\nFORMAT AS PARQUET SERIALIZETOJSON", sql[4])
        self.assertIn("COUNT(*) = 155", sql[5])
        self.assertIn("DELETE FROM raw_data.couriers", sql[6])
        self.assertIn("INSERT INTO raw_data.couriers", sql[7])
        self.assertIn("DELETE FROM control.loaded_files", sql[8])
        self.assertIn("INSERT INTO control.loaded_files", sql[9])
        self.assertIn(new.key, sql[9])
        self.assertNotIn(old.key, sql[9])
        self.assertNotIn("TRUNCATE ", sqlparse.format("\n".join(sql), strip_comments=True).upper())

    @patch.object(loader.run_sql, "submit")
    def test_changed_file_blocks_manifest_and_transaction(self, submit):
        old, new = file("old"), file("new")
        s3 = Mock()
        s3.head_object.return_value = {"ETag": "changed", "ContentLength": new.size, "LastModified": NOW}
        with self.assertRaises(RuntimeError):
            loader.apply_refresh(s3, Mock(), "couriers", membership(old), membership(new), 155, inventory(new))
        s3.put_object.assert_not_called()
        submit.assert_not_called()

    @patch.object(loader.run_sql, "wait_for_statement")
    @patch.object(loader.run_sql, "submit")
    def test_apply_uploads_exact_manifest_then_one_batch(self, submit, wait):
        old, new = file("old"), file("new")
        s3, client = Mock(), Mock()
        s3.head_object.return_value = {"ETag": new.etag, "ContentLength": new.size, "LastModified": NOW}
        submit.return_value = "statement-id"
        loader.apply_refresh(s3, client, "couriers", membership(old), membership(new), 155, inventory(new))
        self.assertEqual(s3.put_object.call_count, 2)
        manifest = json.loads(s3.put_object.call_args_list[0].kwargs["Body"])
        self.assertEqual(manifest, {"entries": [{"url": f"s3://{common.BUCKET}/{new.key}",
                                                  "mandatory": True, "meta": {"content_length": new.size}}]})
        self.assertTrue(s3.put_object.call_args_list[1].kwargs["Key"].endswith(".inventory.json"))
        self.assertEqual(len(submit.call_args.args[1]), 10)
        wait.assert_called_once_with(client, "statement-id", common.TIMEOUT)

    @patch.object(loader.run_sql, "wait_for_statement")
    def test_read_registry_follows_all_pages(self, wait):
        old = file("old")
        client = Mock()
        client.execute_statement.return_value = {"Id": "registry"}
        client.get_paginator.return_value.paginate.return_value = [
            {"Records": []},
            {"Records": [[{"stringValue": "couriers"}, {"stringValue": old.key},
                          {"stringValue": old.etag}, {"longValue": old.size},
                          {"stringValue": "2026-12-23 12:00:00"}]]},
        ]
        self.assertEqual(loader.read_registry(client)["couriers"], membership(old))
        self.assertIn("load_mode = 'snapshot'", client.execute_statement.call_args.kwargs["Sql"])

    @patch.object(loader, "apply_refresh")
    @patch.object(loader, "read_registry")
    @patch.object(common, "list_files")
    @patch.object(loader.boto3, "Session")
    def test_plan_and_unchanged_apply_never_write(self, session, listing, registry, apply):
        old = file("old")
        s3, client, sts = Mock(), Mock(), Mock()
        sts.get_caller_identity.return_value = {"Account": loader.run_sql.EXPECTED_ACCOUNT}
        session.return_value.client.side_effect = {"sts": sts, "s3": s3, "redshift-data": client}.get
        listing.return_value = membership(old)
        registry.return_value = {"couriers": membership(old)}
        self.assertEqual(loader.main(["--dataset", "couriers"]), 0)
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / "inventory.json"
            path.write_text(json.dumps(inventory(old)))
            self.assertEqual(loader.main(["--dataset", "couriers", "--inventory", str(path), "--apply"]), 0)
        apply.assert_not_called()
        s3.put_object.assert_not_called()
