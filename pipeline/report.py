"""Export aggregate results only, after dbt build has passed."""

import json
import os
from pathlib import Path

root = Path(os.environ["C360_WORK"])
if os.getenv("C360_TARGET", "local") == "local":
    import duckdb

    db = duckdb.connect(str(root / "retail.duckdb"), read_only=True)
    schema = "analytics"
else:
    import redshift_connector

    db = redshift_connector.connect(
        host=os.environ["REDSHIFT_HOST"],
        port=5439,
        user=os.environ["REDSHIFT_USER"],
        database=os.getenv("REDSHIFT_DB", "dev"),
        password=os.environ["DBT_ENV_SECRET_RS_PASSWORD"],
        ssl=True,
        sslmode="verify-full",
    )
    schema = "c360_analytics"
try:
    cursor = db.cursor()
    cursor.execute(
        f"select market,segment,customers,orders,net_cents,refunded_cents,visits from {schema}.market_summary order by 1,2"
    )
    rows = [
        dict(
            zip(
                [
                    "market",
                    "segment",
                    "customers",
                    "orders",
                    "net_cents",
                    "refunded_cents",
                    "visits",
                ],
                [market, segment, *map(int, metrics)],
            )
        )
        for market, segment, *metrics in cursor.fetchall()
    ]
finally:
    db.close()
stats = json.loads((root / "counts.json").read_text())
stats["totals"] = {
    k: sum(r[k] for r in rows)
    for k in ("customers", "orders", "net_cents", "refunded_cents", "visits")
}
stats["summary"] = rows
(root / "summary.json").write_text(json.dumps(stats, indent=2) + "\n")
print(stats["totals"])
template = Path(__file__).with_name("dashboard.html").read_text()
encoded = json.dumps(stats).replace("<", "\\u003c")
(root / "dashboard.html").write_text(template.replace("__SUMMARY__", encoded))
