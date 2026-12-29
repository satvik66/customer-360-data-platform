# Customer 360 · Retail analytics

How many shoppers do we have across our website and app, and how much did they spend after refunds? This project links accounts through a verified identity map, preserves membership history and produces one customer record per shopper across three markets.

![Retail snapshot with customer segments and net sales](reports/preview.png)

[Interactive dashboard](reports/dashboard.html) · [Aggregate results](reports/summary.json) · [AWS runbook](AWS.md) · [Airflow DAG](dags/customer_360.py)

Download the dashboard HTML and open it in a browser to filter by market and switch between customer share and net sales share. It is self-contained and contains aggregate values only.

## What the sample reveals

The generated 2025 snapshot has 125,000 web and mobile accounts linked to **100,000 shoppers**. Counting accounts as people would overstate the customer base by 25%. The 45,960 high-value shoppers contributed about 62% of net sales. All data is synthetic, and all monetary inputs are already denominated in USD cents.

| Order reconciliation | Count |
|---|---:|
| Source order events | 1,086,924 |
| Exact retries removed | 10,000 |
| Older revisions superseded | 76,924 |
| Distinct orders | 1,000,000 |
| Missing account links quarantined | 100 |
| Accepted orders | 999,900 |

The local full run reconciled $243,024,688.03 in net sales, $9,711,339.58 in refunds and 400,000 visits. The customer view includes 5,001 people with no accepted purchase.

## Architecture

```mermaid
flowchart TD
    A[Airflow manual snapshot] --> B[EMR Serverless PySpark job]
    C[S3 source Parquet] --> B
    B --> D[S3 silver Parquet]
    B --> E[Quarantine and audit]
    D --> F[Manifest COPY to Redshift]
    E --> F
    F --> G[dbt models and quality tests]
    G --> H[Customer 360 and market summary]
    H --> I[Offline dashboard]
```

Airflow runs four tasks in order. The transform task submits PySpark to EMR Serverless on the AWS target. It can generate fixtures in the run prefix or read four existing Parquet datasets. The load task checks counts and commits all four silver tables together. The model task builds the warehouse with dbt. A failed build blocks the final dashboard export. The local profile runs the same Python and SQL transformations with local Spark and DuckDB. No cloud credentials are required for local tests.

## Local walkthrough

Use Linux or macOS, Bash, Python 3.12 and JDK 21. Two isolated environments keep Airflow's constraints separate from the data tools.

```bash
bash setup.sh
export C360_WORK="$PWD/work"
bash run.sh
.venv/bin/python tests/check.py
.venv/bin/python tests/emr_contract.py
```

Open `work/dashboard.html`. For a smaller run, export `CUSTOMERS=2000 ORDERS=20000` before the walkthrough. Use an empty work directory for each separate project. Each run replaces this project's local snapshot. The checks assume the generated fixture.

### Run through Airflow

```bash
export C360_HOME="$PWD" C360_WORK="$PWD/work"
export AIRFLOW_HOME="$PWD/work/airflow"
export AIRFLOW__CORE__DAGS_FOLDER="$PWD/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=False
.airflow/bin/airflow db migrate
.airflow/bin/airflow dags test customer_360 2025-12-31
```

The DAG is manual, with one active run. Use one host or a shared, durable work directory across workers. Use a separate work directory per environment. The logical date labels the snapshot. The source determines the data window. This is a full refresh. It does not process daily deltas.

### Explore the warehouse

```bash
.venv/bin/python - <<'PY'
import duckdb
db = duckdb.connect("work/retail.duckdb",read_only=True)
db.sql("""
 select market, tier, count(*) as customers, sum(net_cents)/100.0 as net_usd
 from analytics.customer_360
 where account_count > 1
 group by market, tier order by net_usd desc
""").show()
PY
```

| Model | Grain and purpose |
|---|---|
| [dim_customer](warehouse/models/staging/dim_customer.sql) | One version per customer and effective date. Type 2 intervals include the start and exclude the next change date. |
| [fct_orders](warehouse/models/staging/fct_orders.sql) | One latest valid order with the membership tier in effect at purchase. |
| [customer_360](warehouse/models/marts/customer_360.sql) | One current customer. Purchases, visits and accounts are aggregated separately before joining to prevent double counting. |
| [market_summary](warehouse/models/marts/market_summary.sql) | One row per current market and segment. |

Segment precedence is no accepted order, last order over 90 days ago, net sales at least $2,500, multiple orders, then first order. The analysis date is December 31, 2025. The synthetic order mix is designed for correctness checks, not forecasting.

## Quality controls

The pipeline rejects ambiguous identity mappings, conflicting revisions and invalid visits. Exact order retries collapse before revision ranking. Invalid latest orders are quarantined without reviving stale versions. Quarantine above 1% blocks loading. The tested dbt suite covers uniqueness, missing attributes, market codes, historical boundaries and financial reconciliation. Fixture tests also check who had upgraded at checkout and verify rollback by forcing a count mismatch in the local warehouse.

The GitHub Actions workflow uses a smaller local dataset and simulated AWS calls. It requires no AWS role. Live EMR and Redshift execution must be verified in a separately authorized AWS environment.
