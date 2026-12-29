"""Submit an isolated Spark snapshot, wait for EMR Serverless, then publish its load manifest."""

import hashlib
import json
import os
from pathlib import Path
import re
import time
import uuid

import boto3
from load import TABLES


def submit(emr, s3, env, root, sleep=time.sleep):
    bucket = env["C360_BUCKET"]
    if not re.fullmatch(r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]", bucket):
        raise ValueError("Invalid bucket")
    spark = Path(__file__).with_name("spark_job.py").read_bytes()
    source = env.get("C360_INPUT", "")
    if source and not source.startswith("s3://"):
        raise ValueError("EMR input must be an S3 prefix")
    run = env.get("AIRFLOW_CTX_DAG_RUN_ID") or str(uuid.uuid4())
    args = [
        str(int(env.get(k, n))) for k, n in [("CUSTOMERS", 100000), ("ORDERS", 1000000)]
    ]
    token = hashlib.sha256(
        json.dumps([run, bucket, source, args]).encode() + spark
    ).hexdigest()
    prefix = "customer360/runs/" + token
    uri = f"s3://{bucket}/{prefix}"
    root.mkdir(exist_ok=True, parents=True)
    (root / "emr.json").unlink(missing_ok=True)
    s3.put_object(Bucket=bucket, Key=prefix + "/job.py", Body=spark)
    spark_args = [uri, *args] + ([source] if source else [])
    request = dict(
        applicationId=env["EMR_APP_ID"],
        executionRoleArn=env["EMR_JOB_ROLE"],
        clientToken=token,
        executionTimeoutMinutes=30,
        name="customer-360",
        jobDriver={
            "sparkSubmit": {
                "entryPoint": uri + "/job.py",
                "entryPointArguments": spark_args,
                "sparkSubmitParameters": "--conf spark.dynamicAllocation.maxExecutors=4 --conf spark.sql.shuffle.partitions=32",
            }
        },
    )
    job = emr.start_job_run(**request)["jobRunId"]
    print("EMR job", job, flush=True)
    ref = dict(applicationId=env["EMR_APP_ID"], jobRunId=job)
    for _ in range(140):
        status = emr.get_job_run(**ref)["jobRun"]["state"]
        if status == "SUCCESS":
            break
        if status in ("FAILED", "CANCELLED", "CANCELLING"):
            raise RuntimeError(f"EMR job {job} ended in {status}")
        sleep(15)
    else:
        emr.cancel_job_run(**ref)
        raise TimeoutError(job)

    def files(folder, suffix):
        for page in s3.get_paginator("list_objects_v2").paginate(
            Bucket=bucket, Prefix=prefix + "/" + folder + "/"
        ):
            for obj in page.get("Contents", []):
                if obj["Key"].endswith(suffix):
                    yield obj

    (audit,) = files("audit", ".json")
    counts = json.loads(s3.get_object(Bucket=bucket, Key=audit["Key"])["Body"].read())
    for table in TABLES:
        entries = [
            {
                "url": "s3://" + bucket + "/" + obj["Key"],
                "mandatory": True,
                "meta": {"content_length": obj["Size"]},
            }
            for obj in files("silver/" + table, ".parquet")
        ]
        if not entries:
            raise ValueError("Missing Parquet for " + table)
        s3.put_object(
            Bucket=bucket,
            Key=f"{prefix}/{table}.manifest",
            Body=json.dumps({"entries": entries}).encode(),
        )
    (root / "counts.json").write_text(json.dumps(counts))
    (root / "emr.json").write_text(
        json.dumps({"job": job, "prefix": prefix, "bucket": bucket})
    )


if __name__ == "__main__":
    if os.environ.get("C360_TARGET") != "redshift":
        raise SystemExit("Use the redshift target for EMR")
    submit(
        boto3.client("emr-serverless"),
        boto3.client("s3"),
        os.environ,
        Path(os.environ["C360_WORK"]),
    )
