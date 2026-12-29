"""Replace a dedicated silver schema as one transaction, with count checks."""

import json
import os
from pathlib import Path
import re


TABLES = {
    "profiles": "customer_id bigint, market varchar(2), tier varchar(24), valid_from date",
    "identities": "account_id varchar(80), customer_id bigint",
    "orders": "order_id bigint, customer_id bigint, account_id varchar(80), ordered_on date, gross_cents bigint, refund_cents bigint, revision integer",
    "visits": "visit_id bigint, customer_id bigint, visited_on date",
}


def copy_statements(root):
    meta = json.loads((root / "emr.json").read_text())
    bucket, prefix = meta["bucket"], meta["prefix"]
    role = os.environ["C360_COPY_ROLE"]
    if bucket != os.environ["C360_BUCKET"] or not re.fullmatch(
        r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]", bucket
    ):
        raise ValueError("Invalid bucket")
    if not re.fullmatch(r"customer360/runs/[0-9a-f]{64}", prefix):
        raise ValueError("Unexpected prefix")
    if not re.fullmatch(r"arn:aws:iam::[0-9]{12}:role/[A-Za-z0-9+=,.@_/-]+", role):
        raise ValueError("Invalid role")
    return {
        t: f"COPY c360_silver.{t} FROM 's3://{bucket}/{prefix}/{t}.manifest' IAM_ROLE '{role}' MANIFEST FORMAT AS PARQUET"
        for t in TABLES
    }


def replace(conn, counts, statements=None, root=None):
    cur = conn.cursor()
    try:
        cur.execute("BEGIN")
        cur.execute("CREATE SCHEMA IF NOT EXISTS c360_silver")
        for table, ddl in TABLES.items():
            name = "c360_silver." + table
            cur.execute(f"CREATE TABLE IF NOT EXISTS {name} ({ddl})")
            cur.execute(f"DELETE FROM {name}")
            if statements is None:
                cur.execute(
                    f"INSERT INTO {name} SELECT * FROM read_parquet(?)",
                    [str(root / "silver" / table / "*.parquet")],
                )
            else:
                cur.execute(statements[table])
            cur.execute(f"SELECT count(*) FROM {name}")
            if cur.fetchone()[0] != counts[table]:
                raise ValueError(f"Load count mismatch for {table}")
        cur.execute("COMMIT")
    except Exception:
        cur.execute("ROLLBACK")
        raise
    finally:
        cur.close()


def main():
    env = os.environ
    root = Path(env["C360_WORK"])
    counts = json.loads((root / "counts.json").read_text())
    target = env.get("C360_TARGET", "local")
    if target == "local":
        import duckdb

        with duckdb.connect(str(root / "retail.duckdb")) as conn:
            replace(conn, counts, root=root)
    elif target == "redshift":
        import redshift_connector

        conn = redshift_connector.connect(
            host=env["REDSHIFT_HOST"],
            port=5439,
            database=env.get("REDSHIFT_DB", "dev"),
            user=env["REDSHIFT_USER"],
            password=env["DBT_ENV_SECRET_RS_PASSWORD"],
            ssl=True,
            sslmode="verify-full",
        )
        try:
            conn.autocommit = True
            replace(conn, counts, copy_statements(root))
        finally:
            conn.close()
    else:
        raise ValueError("Unknown target")


if __name__ == "__main__":
    main()
