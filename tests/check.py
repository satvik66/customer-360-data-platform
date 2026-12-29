"""Acceptance checks for the deterministic fixture and warehouse replacement."""

import json
import os
import sys
from pathlib import Path

import duckdb

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from pipeline.load import TABLES, replace

root = Path(os.environ["C360_WORK"])
counts = json.loads((root / "counts.json").read_text())
people, orders = (
    int(os.getenv("CUSTOMERS", "100000")),
    int(os.getenv("ORDERS", "1000000")),
)
assert counts["latest_orders"] == orders
assert counts["quarantined"] == (orders + 10006) // 10007
assert counts["order_events"] - counts["distinct_revisions"] == (orders + 99) // 100
assert counts["distinct_revisions"] - orders == (orders + 12) // 13
with duckdb.connect(str(root / "retail.duckdb")) as db:

    def scalar(sql):
        return db.execute(sql).fetchone()[0]

    assert scalar("select count(*) from analytics.customer_360") == people
    assert (
        scalar("select count(*) from analytics.customer_360 where segment='NO_ORDER'")
        >= people // 20
    )
    assert (
        scalar("""select count(*) from analytics.fct_orders
      where (tier_at_purchase='PLUS') <> (customer_id%4=0 and ordered_on>=date '2025-07-01')""")
        == 0
    )
    assert (
        scalar("""select count(*) from analytics.fct_orders
      where refund_cents <> case when order_id%13=0 then floor(gross_cents/2) else 0 end""")
        == 0
    )
    expected = scalar("select sum(net_cents) from analytics.customer_360")
    assert expected == scalar(
        "select sum(gross_cents-refund_cents) from c360_silver.orders"
    )
    db.execute("insert into c360_silver.identities values ('rollback-probe',-1)")
    try:
        replace(db, dict(counts, orders=-1), root=root)
        raise AssertionError("Mismatch accepted")
    except ValueError as exc:
        assert "Load count mismatch" in str(exc)
        assert (
            scalar("select count(*) from c360_silver.identities where customer_id=-1")
            == 1
        )
    finally:
        db.execute("delete from c360_silver.identities where customer_id=-1")

print("Fixture, history, refunds, revenue and rollback checks passed")
