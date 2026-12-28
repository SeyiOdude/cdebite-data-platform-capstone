"""Execute version-controlled SQL files through the Redshift Data API.

Each SQL file represents one logical operation and may contain multiple
statements. Statements run in file order, in one Data API batch when needed.

By default, preview the SQL without calling AWS. Add --apply to execute it.

Examples, from the repository root:
    uv run python -m cdebite.warehouse.run_sql sql/redshift/couriers/initial_load.sql
    uv run python -m cdebite.warehouse.run_sql sql/redshift/couriers/initial_load.sql --apply
    uv run python -m cdebite.warehouse.run_sql sql/redshift/couriers/validate.sql --apply
"""

import argparse
import csv
import sys
import time
from pathlib import Path

import boto3
import sqlparse
from botocore.exceptions import BotoCoreError, ClientError
from sqlparse import tokens as sql_tokens
from sqlparse.exceptions import SQLParseError


# These settings match the existing Terraform development environment.
# AWS credentials are obtained from the named profile, not stored here.
AWS_PROFILE = "cdebite-target"
AWS_REGION = "eu-north-1"
EXPECTED_ACCOUNT = "000000000000"
WORKGROUP = "cdebite-dev-workgroup"
DATABASE = "cdebite"
MAX_BATCH_STATEMENTS = 40


def read_sql(path):
    """Read one SQL file and return its executable statements in order."""
    if not path.is_file() or path.suffix.lower() != ".sql":
        raise ValueError(f"Expected a SQL file (not a directory): {path}")

    # Use a SQL-aware parser rather than splitting on every semicolon.
    # Strings, quoted identifiers and comments can themselves contain semicolons.
    sql = path.read_text(encoding="utf-8")
    try:
        parsed = sqlparse.parse(sql)
    except SQLParseError as error:
        raise ValueError(f"Could not split SQL file {path}: {error}") from error

    statements = []
    for statement in parsed:
        # Ignore blank, comment-only and semicolon-only fragments.
        # Keep comments on real statements so the preview remains readable.
        significant = [
            token for token in statement.flatten()
            if not token.is_whitespace and token.ttype not in sql_tokens.Comment
            and not (token.ttype in sql_tokens.Punctuation and token.value == ";")
        ]
        if significant:
            statements.append(str(statement).strip())

    # Redshift limits a batch by the number of statements, not files.
    if not 1 <= len(statements) <= MAX_BATCH_STATEMENTS:
        raise ValueError(
            f"{path}: expected 1 to {MAX_BATCH_STATEMENTS} SQL statements; "
            f"found {len(statements)}."
        )

    # sqlparse separates statements; Redshift still checks SQL syntax.
    return statements


def connect():
    """Authenticate to the intended AWS account and return a Data API client."""
    session = boto3.Session(profile_name=AWS_PROFILE, region_name=AWS_REGION)

    # Prevent accidental execution against a misconfigured AWS profile.
    identity = session.client("sts").get_caller_identity()
    if identity["Account"] != EXPECTED_ACCOUNT:
        raise RuntimeError("AWS profile points to an unexpected account.")

    return session.client("redshift-data")


def submit(client, statements):
    """Submit one statement or execute a batch transaction in file order."""
    connection = {"WorkgroupName": WORKGROUP, "Database": DATABASE}

    # The API executes one SQL statement at a time with execute_statement.
    # Multiple statements use batch_execute_statement, whose default is
    # a single transaction: failure rolls back the transactional batch.
    if len(statements) == 1:
        response = client.execute_statement(**connection, Sql=statements[0])
    else:
        response = client.batch_execute_statement(**connection, Sqls=statements)

    return response["Id"]


def wait_for_statement(client, statement_id, timeout):
    """Poll the asynchronous statement until it finishes, fails or times out."""
    deadline = time.monotonic() + timeout
    previous_status = None

    while True:
        result = client.describe_statement(Id=statement_id)
        status = result["Status"]

        # Print status changes, rather than flooding the terminal each poll.
        if status != previous_status:
            print(f"Status: {status}", flush=True)
            previous_status = status

        if status == "FINISHED":
            return result

        if status in {"FAILED", "ABORTED"}:
            # Include any failed substatement from a transaction for diagnosis.
            errors = [result.get("Error") or status]
            for child in result.get("SubStatements", []):
                if child.get("Error"):
                    errors.append(f"{child['Id']}: {child['Error']}")
            raise RuntimeError("\n".join(errors))

        if time.monotonic() >= deadline:
            # Stopping polling does not cancel the statement on Redshift.
            # The operator must check the existing ID before resubmitting.
            raise TimeoutError(
                f"Timed out waiting for {statement_id}. "
                "The SQL may still be running; check its status before retrying."
            )

        time.sleep(2)


def decode_field(field):
    """Convert a Data API field to an ordinary Python value for display."""
    if field.get("isNull"):
        return "NULL"

    for key in ("stringValue", "longValue", "doubleValue", "booleanValue", "blobValue"):
        if key in field:
            value = field[key]
            return value.hex() if isinstance(value, bytes) else value

    return ""


def print_result(client, statement_id):
    """Print a SELECT result with a header, following all result pages."""
    # The API returns typed fields instead of plain SQL rows. Decode them
    # and use tab-delimited output to keep simple validation results legible.
    writer = csv.writer(sys.stdout, delimiter="\t", lineterminator="\n")
    header_written = False
    paginator = client.get_paginator("get_statement_result")

    for page in paginator.paginate(Id=statement_id):
        if not header_written:
            writer.writerow([col.get("label") or col["name"]
                             for col in page["ColumnMetadata"]])
            header_written = True
        for row in page.get("Records", []):
            writer.writerow([decode_field(field) for field in row])


def main(argv=None):
    """Parse the command line, preview or execute SQL, and return an exit code."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("path", type=Path, help="SQL file containing one or more statements")
    parser.add_argument("--apply", action="store_true", help="Execute; default is preview")
    parser.add_argument("--timeout", type=int, default=600, help="Polling timeout in seconds")
    args = parser.parse_args(argv)

    if args.timeout <= 0:
        parser.error("--timeout must be positive")

    statement_id = None

    try:
        statements = read_sql(args.path)

        # Print a concise run summary. Show the SQL itself only in preview mode.
        print(f"Target: {WORKGROUP} / {DATABASE} ({AWS_REGION})")
        print(f"SQL file: {args.path}")
        print(f"Statements: {len(statements)}")

        if not args.apply:
            for index, sql in enumerate(statements, start=1):
                print(f"\n--- Statement {index} of {len(statements)} ---")
                print(sql)
            print("\nPREVIEW ONLY: no AWS calls or database changes.")
            return 0

        client = connect()
        statement_id = submit(client, statements)
        print(f"\nStatement ID: {statement_id}", flush=True)
        result = wait_for_statement(client, statement_id, args.timeout)

        # A batch can contain multiple SELECT statements. Use the individual
        # substatement IDs to retrieve their results after the batch succeeds.
        for item in result.get("SubStatements") or [result]:
            if item.get("HasResultSet"):
                print(f"\nResult for {item['Id']}:")
                print_result(client, item["Id"])

        print("\nSQL execution completed successfully.")
        return 0

    except KeyboardInterrupt:
        print("\nInterrupted locally. SQL execution may continue in Redshift.", file=sys.stderr)
        if statement_id:
            print(f"Check statement ID: {statement_id}", file=sys.stderr)
        return 130
    except (OSError, ValueError, RuntimeError, TimeoutError, BotoCoreError, ClientError) as error:
        print(f"ERROR: {error}", file=sys.stderr)
        if statement_id:
            print(f"Statement ID: {statement_id}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    # A nonzero exit code lets future Airflow tasks detect failures.
    raise SystemExit(main())
