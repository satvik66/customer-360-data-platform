"""Deterministic retail fixtures followed by the same Parquet transformation used for external inputs."""

import json
import os
import sys
from pathlib import Path
from pyspark.sql import SparkSession, Window, functions as F

EMR = len(sys.argv) > 1
ROOT = (
    sys.argv[1].rstrip("/")
    if EMR
    else str(Path(os.getenv("C360_WORK", "work")).resolve())
)
EXTERNAL = (
    (sys.argv[4] if len(sys.argv) > 4 else "") if EMR else os.getenv("C360_INPUT", "")
)
RAW = EXTERNAL.rstrip("/") if EXTERNAL else ROOT + "/bronze"
CLEAN = ROOT + "/silver"


def write(df, path):
    df.write.mode("overwrite").parquet(str(path))


def generate(s, people, orders):
    if people < 10 or orders < 100:
        raise ValueError("Use at least 10 customers and 100 orders")
    profiles = s.range(people).selectExpr(
        "id as customer_id",
        "element_at(array('US','CA','MX'), cast(id%3 as int)+1) as market",
        "'STANDARD' as tier",
        "date '2025-01-01' as valid_from",
    )
    upgrades = profiles.where("customer_id%4=0").selectExpr(
        "customer_id", "market", "'PLUS' as tier", "date '2025-07-01' as valid_from"
    )
    write(profiles.union(upgrades), RAW + "/profiles")
    accounts = profiles.selectExpr(
        "concat('web-',customer_id) as account_id", "customer_id"
    )
    mobile = profiles.where("customer_id%4=0").selectExpr(
        "concat('app-',customer_id)", "customer_id"
    )
    write(accounts.union(mobile), RAW + "/identities")

    base = s.range(orders).selectExpr(
        "id as order_id",
        f"pmod(xxhash64(id, 17),{people * 95 // 100}) as cid",
        "date_add(date '2025-01-01',cast(pmod(xxhash64(id,11),365) as int)) as ordered_on",
        "cast(500+pmod(xxhash64(id,9),49501) as bigint) as gross_cents",
    )
    events = base.selectExpr(
        "order_id",
        """case when order_id%10007=0 then 'unlinked'
                when cid%4=0 and order_id%2=0 then concat('app-',cid)
                else concat('web-',cid) end as account_id""",
        "ordered_on",
        "gross_cents",
        "cast(0 as bigint) as refund_cents",
        "1 as revision",
    )
    corrections = events.where("order_id%13=0").selectExpr(
        "order_id",
        "account_id",
        "ordered_on",
        "gross_cents",
        "cast(floor(gross_cents/2) as bigint) as refund_cents",
        "2 as revision",
    )
    write(
        events.union(corrections).union(events.where("order_id%100=0")), RAW + "/orders"
    )
    visits = s.range(people * 4).selectExpr(
        "id as visit_id",
        f"concat('web-',pmod(xxhash64(id,22),{people})) as account_id",
        "date_add(date '2025-01-01',cast(pmod(xxhash64(id,33),365) as int)) as visited_on",
    )
    write(visits, RAW + "/visits")


def transform(s):
    def read(name):
        return s.read.parquet(RAW + "/" + name)

    profiles = read("profiles").distinct()
    identities = read("identities").distinct()
    for frame, keys in [
        (profiles, ["customer_id", "valid_from"]),
        (identities, ["account_id"]),
    ]:
        if frame.groupBy(*keys).count().where("count>1").take(1):
            raise ValueError(f"Ambiguous keys in {keys}")
    if identities.join(
        profiles.select("customer_id").distinct(), "customer_id", "left_anti"
    ).take(1):
        raise ValueError("Unknown customer in identity bridge")
    write(
        profiles.select("customer_id", "market", "tier", "valid_from"),
        CLEAN + "/profiles",
    )
    write(identities.select("account_id", "customer_id"), CLEAN + "/identities")
    raw = read("orders")
    # Exact retries collapse. Conflicting versions are rejected instead of resolved arbitrarily.
    revisions = raw.distinct().cache()
    if revisions.groupBy("order_id", "revision").count().where("count>1").take(1):
        raise ValueError("Conflicting payload for one order revision")
    ranked = Window.partitionBy("order_id").orderBy(F.desc("revision"))
    latest = revisions.withColumn("rn", F.row_number().over(ranked)).where("rn=1")
    resolved = (
        latest.join(identities, "account_id", "left")
        .withColumn(
            "reason",
            F.when(F.col("customer_id").isNull(), "UNLINKED").when(
                F.expr(
                    "order_id is null or revision is null or ordered_on is null or gross_cents is null or refund_cents is null or gross_cents<=0 or refund_cents<0 or refund_cents>gross_cents"
                ),
                "INVALID_ORDER",
            ),
        )
        .cache()
    )
    write(resolved.where("reason is not null"), ROOT + "/quarantine")
    write(
        resolved.where("reason is null").select(
            "order_id",
            "customer_id",
            "account_id",
            "ordered_on",
            "gross_cents",
            "refund_cents",
            "revision",
        ),
        CLEAN + "/orders",
    )
    visits = read("visits").distinct().join(identities, "account_id", "left")
    if visits.where("customer_id is null or visited_on is null").take(1):
        raise ValueError("Invalid visit")
    write(visits.select("visit_id", "customer_id", "visited_on"), CLEAN + "/visits")
    counts = {
        k: s.read.parquet(str(CLEAN + "/" + k)).count()
        for k in ("orders", "identities", "profiles", "visits")
    }
    counts.update(
        order_events=raw.count(),
        distinct_revisions=revisions.count(),
        latest_orders=resolved.count(),
        quarantined=resolved.where("reason is not null").count(),
    )
    if (
        counts["orders"] + counts["quarantined"] != counts["latest_orders"]
        or counts["quarantined"] > counts["latest_orders"] * 0.01
    ):
        raise ValueError(f"Order reconciliation failed: {counts}")
    if EMR:
        s.createDataFrame([counts]).coalesce(1).write.mode("overwrite").json(
            ROOT + "/audit"
        )
    else:
        Path(ROOT, "counts.json").write_text(json.dumps(counts, indent=2))
    print(counts)


if __name__ == "__main__":
    if not EMR:
        Path(ROOT).mkdir(parents=True, exist_ok=True)
        Path(ROOT, "counts.json").unlink(missing_ok=True)
    builder = SparkSession.builder.appName("Customer360")
    if not EMR:
        builder = builder.config("spark.sql.shuffle.partitions", "12").config(
            "spark.ui.enabled", "false"
        )
    spark = builder.getOrCreate()
    try:
        if not EXTERNAL:
            people, orders = (
                sys.argv[2:4]
                if EMR
                else (os.getenv("CUSTOMERS", "100000"), os.getenv("ORDERS", "1000000"))
            )
            generate(spark, int(people), int(orders))
        transform(spark)
    finally:
        spark.stop()
