"""Offline tests for planning, manifest rendering and execution safeguards."""

import json
import unittest
from datetime import datetime, timezone
from unittest.mock import Mock, patch

from cdebite.warehouse import incremental as loader


NOW = datetime(2026, 12, 23, 12, 0, tzinfo=timezone.utc)
PREFIX = loader.DATASETS["orders"]


def file(name, etag="abc", prefix=PREFIX):
    """Produce small synthetic file identities, not real S3 objects."""
    return loader.File(prefix + name + ".parquet", etag, 1024, NOW)


class IncrementalTests(unittest.TestCase):
    # Plan decisions must be independent of AWS or the database.
    def test_only_new_keys_are_planned(self):
        old, new = file("old"), file("new")
        current = {old.key: old, new.key: new}
        self.assertEqual(loader.plan_files(current, {old.key: old}), ([new], 1, [], []))

    def test_missing_and_changed_keys_are_detected(self):
        old, gone = file("old"), file("gone")
        updated = file("old", etag="different")
        self.assertEqual(
            loader.plan_files({updated.key: updated}, {old.key: old, gone.key: gone}),
            ([], 0, [gone.key], [updated.key]),
        )

    def test_empty_registry_refuses_reload(self):
        old = file("old")
        with self.assertRaises(RuntimeError):
            loader.plan_files({old.key: old}, {})

    def test_manifest_uses_exact_paths_and_lengths(self):
        new = file("new")
        self.assertEqual(json.loads(loader.manifest_body([new])), {"entries": [{
            "url": f"s3://{loader.BUCKET}/{new.key}",
            "mandatory": True, "meta": {"content_length": new.size},
        }]})

    # All changes belong to the same database transaction, in this order.
    def test_sql_template_order_and_scope(self):
        new = file("new")
        sql = loader.batch_sql("orders", [new], "s3://example/manifest.json", "test-id", NOW)
        self.assertEqual(len(sql), 5)
        self.assertIn("LOCK TABLE control.loaded_files", sql[0])
        self.assertIn("SMALLINT NOT NULL", sql[1])
        self.assertIn("SELECT CASE WHEN COUNT(*) = 0 THEN 1 ELSE NULL END", sql[2])
        self.assertIn(new.key, sql[2])
        self.assertIn("COPY raw_data.orders", sql[3])
        self.assertIn("MANIFEST", sql[3])
        self.assertIn("SERIALIZETOJSON", sql[3])
        self.assertIn("INSERT INTO control.loaded_files", sql[4])
        self.assertIn("transactional_copy", sql[4])
        self.assertIn(new.key, sql[4])

    def test_telemetry_copy_uses_flat_parquet(self):
        new = file("new", prefix=loader.DATASETS["app_events"])
        sql = loader.batch_sql("app_events", [new], "s3://example/manifest.json", "id", NOW)
        self.assertNotIn("SERIALIZETOJSON", sql[3])

    def test_snapshots_and_duplicate_batch_keys_rejected(self):
        new = file("new")
        with self.assertRaises(ValueError):
            loader.batch_sql("couriers", [new], "s3://example/m", "id", NOW)
        with self.assertRaises(ValueError):
            loader.batch_sql("orders", [new, new], "s3://example/m", "id", NOW)

    def test_qa_scope_targets_only_isolated_resources(self):
        scope = loader.Scope("abcdef123456")
        new = file("qa", prefix=scope.datasets["orders"])
        uri = f"s3://{loader.BUCKET}/{scope.manifest_prefix}orders/test.json"
        sql = loader.batch_sql("orders", [new], uri, "test", NOW, scope=scope)
        joined = "\n".join(sql)
        self.assertIn("LOCK TABLE qa_incremental_abcdef123456.loaded_files", joined)
        self.assertIn("COPY qa_incremental_abcdef123456.orders", joined)
        self.assertNotIn("raw_data.", joined)
        self.assertNotIn("control.loaded_files", joined)
        self.assertIn("/raw/_qa_incremental/", loader.manifest_body([new]).decode())

    def test_production_and_qa_prefixes_cannot_be_mixed(self):
        scope = loader.Scope("abcdef123456")
        prod, qa = file("prod"), file("qa", prefix=scope.datasets["orders"])
        with self.assertRaises(ValueError):
            loader.batch_sql("orders", [prod], "s3://example/m", "id", NOW, scope=scope)
        with self.assertRaises(ValueError):
            loader.batch_sql("orders", [qa], "s3://example/m", "id", NOW)
        with self.assertRaises(ValueError):
            loader.Scope("raw_data")

    @patch.object(loader.run_sql, "wait_for_statement")
    def test_qa_registry_read_never_queries_the_production_ledger(self, wait):
        scope = loader.Scope("abcdef123456")
        client = Mock()
        client.execute_statement.return_value = {"Id": "qa-registry"}
        client.get_paginator.return_value.paginate.return_value = [{"Records": []}]
        self.assertEqual(loader.read_registry(client, scope=scope), {"orders": {}})
        sql = client.execute_statement.call_args.kwargs["Sql"]
        self.assertIn("FROM qa_incremental_abcdef123456.loaded_files", sql)
        self.assertNotIn("control.loaded_files", sql)

    @patch.object(loader.run_sql, "submit")
    @patch.object(loader.run_sql, "wait_for_statement")
    def test_qa_apply_uses_qa_manifest_prefix(self, wait, submit):
        scope = loader.Scope("abcdef123456")
        new = file("new", prefix=scope.datasets["orders"])
        client, s3 = Mock(), Mock()
        s3.head_object.return_value = {"ETag": '"abc"', "ContentLength": new.size, "LastModified": NOW}
        submit.return_value = "qa-statement"
        loader.apply_batch(s3, client, "orders", [new], scope=scope)
        key = s3.put_object.call_args.kwargs["Key"]
        self.assertTrue(key.startswith(scope.manifest_prefix))
        self.assertNotIn("manifests/redshift/", key)
        self.assertIn("COPY qa_incremental_abcdef123456.orders", submit.call_args.args[1][3])

    # Read-only mode and no-op apply must never submit a COPY.
    @patch.object(loader, "apply_batch")
    @patch.object(loader, "list_files")
    def test_preview_never_applies(self, listing, apply):
        old, new = file("old"), file("new")
        listing.return_value = {old.key: old, new.key: new}
        self.assertEqual(loader.run_dataset(Mock(), Mock(), "orders", {"orders": {old.key: old}}, False), (1, 1))
        apply.assert_not_called()

    @patch.object(loader, "apply_batch")
    @patch.object(loader, "list_files")
    def test_no_new_files_is_noop(self, listing, apply):
        old = file("old")
        listing.return_value = {old.key: old}
        self.assertEqual(loader.run_dataset(Mock(), Mock(), "orders", {"orders": {old.key: old}}, True), (1, 0))
        apply.assert_not_called()

    @patch.object(loader, "apply_batch")
    @patch.object(loader, "list_files")
    def test_mutation_blocks_apply(self, listing, apply):
        old, updated = file("old"), file("old", etag="changed")
        listing.return_value = {updated.key: updated}
        with self.assertRaises(RuntimeError):
            loader.run_dataset(Mock(), Mock(), "orders", {"orders": {old.key: old}}, True)
        apply.assert_not_called()

    # The live AWS calls are mocked: this tests ordering, not Redshift syntax.
    @patch.object(loader.run_sql, "submit")
    @patch.object(loader.run_sql, "wait_for_statement")
    def test_apply_rechecks_objects_and_submits_one_batch(self, wait, submit):
        new = file("new")
        s3, client = Mock(), Mock()
        s3.head_object.return_value = {"ETag": '"abc"', "ContentLength": new.size, "LastModified": NOW}
        submit.return_value = "statement-id"
        manager = Mock()
        manager.attach_mock(s3.head_object, "head")
        manager.attach_mock(s3.put_object, "put")
        manager.attach_mock(submit, "submit")
        manager.attach_mock(wait, "wait")
        loader.apply_batch(s3, client, "orders", [new])
        self.assertEqual([call[0] for call in manager.mock_calls], ["head", "put", "submit", "wait"])
        self.assertEqual(len(submit.call_args.args[1]), 5)
        self.assertTrue(s3.put_object.call_args.kwargs["Key"].startswith("manifests/redshift/orders/"))
        wait.assert_called_once_with(client, "statement-id", loader.TIMEOUT)

    @patch.object(loader.run_sql, "submit")
    def test_changed_head_metadata_blocks_manifest_and_copy(self, submit):
        new = file("new")
        s3 = Mock()
        s3.head_object.return_value = {"ETag": '"changed"', "ContentLength": new.size, "LastModified": NOW}
        with self.assertRaises(RuntimeError):
            loader.apply_batch(s3, Mock(), "orders", [new])
        s3.put_object.assert_not_called()
        submit.assert_not_called()

    @patch.object(loader.run_sql, "wait_for_statement")
    def test_registry_reads_every_page(self, wait):
        one, two = file("one"), file("two")
        client = Mock()
        client.execute_statement.return_value = {"Id": "registry-id"}

        def record(item):
            return [{"stringValue": "orders"}, {"stringValue": item.key},
                    {"stringValue": item.etag}, {"longValue": item.size},
                    {"stringValue": "2026-12-23 12:00:00"}]

        client.get_paginator.return_value.paginate.return_value = [
            {"Records": [record(one)]}, {"Records": [record(two)]}
        ]
        actual = loader.read_registry(client)
        self.assertEqual(actual["orders"], {one.key: one, two.key: two})
        wait.assert_called_once_with(client, "registry-id", loader.TIMEOUT)


if __name__ == "__main__":
    unittest.main()
