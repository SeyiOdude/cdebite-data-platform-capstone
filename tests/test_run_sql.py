"""Offline tests for multi-statement SQL files and Redshift Data API routing.

All AWS interactions are mocked. No account, credentials or warehouse is needed.
"""

import contextlib
import io
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

import sqlparse

from cdebite.warehouse import run_sql


class RunSqlTests(unittest.TestCase):
    """Check SQL reading and API submission independently of AWS."""

    def setUp(self):
        # Each test gets a temporary file outside the project SQL tree.
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "test.sql"

    def write_sql(self, text):
        """Write test SQL and return its executable statements."""
        self.path.write_text(text, encoding="utf-8")
        return run_sql.read_sql(self.path)

    def test_single_statement(self):
        self.assertEqual(self.write_sql("SELECT 1;"), ["SELECT 1;"])

    def test_comments_and_quoted_semicolons(self):
        # Semicolons inside these SQL constructs must not split a statement.
        text = (
            "-- comment with ;\n"
            'SELECT \'a;b\' AS "column;name";\n'
            "/* another ; comment */ SELECT 'it''s;a';\n"
            "SELECT $$body;still body$$;\n"
            "-- trailing ; comment\n"
            ";"
        )
        statements = self.write_sql(text)
        self.assertEqual(len(statements), 3)
        self.assertIn("'a;b'", statements[0])
        self.assertIn('"column;name"', statements[0])
        self.assertIn("'it''s;a'", statements[1])
        self.assertIn("$$body;still body$$", statements[2])

    def test_empty_or_comment_only_files_rejected(self):
        for text in ("", "  \n", "-- nothing;\n", "/* nothing; */", "; ;"):
            with self.subTest(text=text):
                with self.assertRaises(ValueError):
                    self.write_sql(text)

    def test_statement_limit(self):
        limit = run_sql.MAX_BATCH_STATEMENTS
        self.assertEqual(len(self.write_sql("SELECT 1;\n" * limit)), limit)
        with self.assertRaises(ValueError):
            self.write_sql("SELECT 1;\n" * (limit + 1))

    def test_directory_rejected(self):
        # A directory could mix initial loads and validation, so require a file.
        with self.assertRaises(ValueError):
            run_sql.read_sql(self.path.parent)

    def test_single_statement_uses_execute_statement(self):
        client = Mock()
        client.execute_statement.return_value = {"Id": "single"}
        statements = self.write_sql("SELECT 1;")
        self.assertEqual(run_sql.submit(client, statements), "single")
        client.execute_statement.assert_called_once_with(
            WorkgroupName=run_sql.WORKGROUP, Database=run_sql.DATABASE,
            Sql="SELECT 1;",
        )
        client.batch_execute_statement.assert_not_called()

    def test_multi_statement_batch_preserves_order(self):
        client = Mock()
        client.batch_execute_statement.return_value = {"Id": "batch"}
        statements = self.write_sql(
            "CREATE SCHEMA IF NOT EXISTS raw_data;\n"
            "CREATE TABLE raw_data.test (id BIGINT);\n"
            "INSERT INTO raw_data.test VALUES (1);"
        )
        self.assertEqual(run_sql.submit(client, statements), "batch")
        client.batch_execute_statement.assert_called_once_with(
            WorkgroupName=run_sql.WORKGROUP, Database=run_sql.DATABASE,
            Sqls=statements,
        )
        client.execute_statement.assert_not_called()

    def test_preview_never_contacts_aws(self):
        self.write_sql("SELECT 1; SELECT 2;")
        output = io.StringIO()
        with patch.object(run_sql, "connect") as connect:
            with contextlib.redirect_stdout(output):
                self.assertEqual(run_sql.main([str(self.path)]), 0)
            connect.assert_not_called()
        self.assertIn("Statements: 2", output.getvalue())
        self.assertIn("PREVIEW ONLY", output.getvalue())

    def test_apply_reports_failed_batch(self):
        self.write_sql("SELECT 1; SELECT 2;")
        client = Mock()
        client.batch_execute_statement.return_value = {"Id": "batch"}
        client.describe_statement.return_value = {
            "Status": "FAILED", "Error": "example failure",
            "SubStatements": [{"Id": "batch:2", "Error": "statement failed"}],
        }
        errors = io.StringIO()
        with patch.object(run_sql, "connect", return_value=client):
            with contextlib.redirect_stdout(io.StringIO()):
                with contextlib.redirect_stderr(errors):
                    self.assertEqual(run_sql.main([str(self.path), "--apply"]), 1)
        self.assertIn("statement failed", errors.getvalue())
        self.assertIn("batch", errors.getvalue())

    def test_apply_success_is_concise(self):
        self.write_sql("SELECT 1; SELECT 2;")
        client = Mock()
        client.batch_execute_statement.return_value = {"Id": "batch"}
        client.describe_statement.return_value = {
            "Status": "FINISHED", "Id": "batch", "HasResultSet": False,
        }
        output = io.StringIO()
        with patch.object(run_sql, "connect", return_value=client):
            with contextlib.redirect_stdout(output):
                self.assertEqual(run_sql.main([str(self.path), "--apply"]), 0)
        self.assertIn("SQL execution completed successfully", output.getvalue())
        self.assertNotIn("SELECT 1;", output.getvalue())

    def test_all_initial_loads_and_validations(self):
        # Ensure every dataset still has exactly one initial load and validation.
        root = Path(__file__).resolve().parents[1] / "sql/redshift"
        loads = sorted(root.glob("*/initial_load.sql"))
        self.assertEqual(len(loads), 12)
        self.assertFalse(list(root.glob("*/initial_load/")))
        for file in loads:
            with self.subTest(dataset=file.parent.name):
                statements = run_sql.read_sql(file)
                self.assertEqual(len(statements), 3)
                # Strip comments for assertion only; execution preserves them.
                commands = [
                    sqlparse.format(sql, strip_comments=True).strip().upper()
                    for sql in statements
                ]
                self.assertTrue(commands[0].startswith("CREATE SCHEMA IF NOT EXISTS RAW_DATA;"))
                self.assertTrue(commands[1].startswith("CREATE TABLE RAW_DATA."))
                self.assertTrue(commands[2].startswith("COPY RAW_DATA."))
                self.assertEqual(len(run_sql.read_sql(file.parent / "validate.sql")), 1)
        self.assertEqual(len(run_sql.read_sql(root / "validate_all.sql")), 1)


if __name__ == "__main__":
    unittest.main()
