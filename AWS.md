# Airflow → Amazon EMR Serverless → Amazon Redshift

This path submits a billable EMR Spark job and writes to a dedicated S3 prefix and warehouse schemas. It never provisions an application, bucket or warehouse. The default target is local. No AWS credentials are stored in the repository.

## Prerequisites

- An existing EMR Serverless Spark application with auto-start and auto-stop enabled, capacity for the driver and at least one executor, and a compatible Python 3 and Spark 3.5+ runtime. Configure an application-level maximum capacity and approved budget first.
- A dedicated private S3 bucket in the same region as EMR and Redshift. Apply encryption, public access blocks and lifecycle expiration to the project prefix according to your retention policy.
- A Redshift database reachable from the Airflow worker on port 5439. Reserve the schemas c360_silver and c360_analytics exclusively for this demo. A successful load replaces the four silver tables' contents, including during retries.
- The Airflow runtime identity needs scoped EMR Serverless StartJobRun, GetJobRun and CancelJobRun access, iam:PassRole restricted to the EMR job role, and permissions to list the run prefix, upload code and manifests, and read audit data. The job role must trust EMR Serverless, read the source and script, and manage Spark outputs within the run prefix. The cluster COPY role needs read and list access for the manifests and Parquet objects. Grant KMS permissions only where required. The database user needs rights to create and manage the two dedicated schemas and their tables.

## Run

Set the following environment variables on the worker, sourcing passwords from a secret manager. Never commit credentials or include them in a command line. Set up the local tools and Airflow metadata database as shown in the README.

| Variable | Meaning |
|---|---|
| C360_TARGET | redshift |
| AWS_DEFAULT_REGION | Region shared by the services |
| C360_BUCKET | Bucket name without s3:// |
| EMR_APP_ID | Spark application ID |
| EMR_JOB_ROLE | EMR job execution role ARN |
| C360_COPY_ROLE | Redshift COPY role ARN |
| REDSHIFT_HOST, REDSHIFT_DB, REDSHIFT_USER | Database endpoint, database name and user |
| DBT_ENV_SECRET_RS_PASSWORD | Warehouse password injected at runtime |
| C360_INPUT | Optional S3 prefix containing profiles, identities, orders and visits directories. Omit to generate the fixture. |

After authorizing costs, trigger customer_360 once through Airflow. For a development run, the equivalent CLI is `.airflow/bin/airflow dags test customer_360 2025-12-31`. With C360_TARGET=redshift, this command makes real AWS calls. The job is limited to 30 minutes with a maximum of four dynamically allocated executors. This is not a spending cap.

## Data contract

Use the [ordered Parquet schema](pipeline/load.py) for silver outputs. In bronze, orders have the same columns except customer_id, and visits use account_id instead of customer_id. Dates are Parquet DATE, monetary fields and IDs are BIGINT except account_id (string), revision is INT. Profiles carry customer_id, market, tier and valid_from. The identity bridge must have a single verified customer per account. Do not use production personal data. This demo expects a complete synthetic 2025 snapshot with normalized USD cents.

## Failure handling

The transform task includes the DAG run ID, script bytes and arguments in its submission token. Retrying the same request reattaches to the same job. Start a fresh DAG run after a terminal job failure. Each job writes to a separate customer360/runs prefix. The loader builds mandatory manifests from only Parquet files, with exact content lengths. Load counts are compared with EMR audit data before commit. On failure, inspect the EMR job ID, quarantine and Airflow logs. Redshift silver replacement is transactional. dbt rebuilds downstream tables individually, so treat a failed model run as unpublished. Consumers requiring atomic cross-model promotion need a separate publication layer.

## Offline validation

```bash
export C360_WORK="$PWD/work"
.venv/bin/python tests/emr_contract.py
.venv/bin/dbt compile --target redshift --no-introspect --no-populate-cache --profiles-dir warehouse --project-dir warehouse
```

The first check validates the submission shape with botocore and simulates polling, manifest assembly and failure recovery. The second compiles Redshift SQL without connecting. Neither verifies cloud permissions, network paths or real COPY execution.
