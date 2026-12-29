"""No credentials or network. Validate AWS request shapes and failure handling."""

import io
import json
import os
import sys
import tempfile
from pathlib import Path
from unittest.mock import Mock, patch

import botocore.session
from botocore.validate import validate_parameters

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "pipeline"))
from load import TABLES, copy_statements
from emr import submit

env = dict(
    C360_BUCKET="example-bucket",
    C360_COPY_ROLE="arn:aws:iam::000000000000:role/example",
    EMR_APP_ID="00abcdef12345678",
    EMR_JOB_ROLE="arn:aws:iam::000000000000:role/emr",
    AIRFLOW_CTX_DAG_RUN_ID="manual_fixture",
)
emr, s3 = Mock(), Mock()
emr.start_job_run.return_value = {"jobRunId": "job"}
emr.get_job_run.side_effect = [
    {"jobRun": {"state": s}} for s in ["RUNNING", "SUCCESS", "FAILED"]
]


def listing(Bucket, Prefix):
    name = "part.json" if Prefix.endswith("/audit/") else "part.parquet"
    return [
        {
            "Contents": [
                {"Key": Prefix + name, "Size": 17},
                {"Key": Prefix + "_SUCCESS", "Size": 0},
            ]
        }
    ]


s3.get_paginator.return_value.paginate.side_effect = listing
s3.get_object.return_value = {
    "Body": io.BytesIO(json.dumps(dict.fromkeys(TABLES, 100)).encode())
}
with tempfile.TemporaryDirectory() as temp, patch.dict(os.environ, env):
    root = Path(temp)
    submit(emr, s3, env, root, lambda _: None)
    request = emr.start_job_run.call_args.kwargs
    shape = (
        botocore.session.get_session()
        .get_service_model("emr-serverless")
        .operation_model("StartJobRun")
        .input_shape
    )
    validate_parameters(request, shape)
    assert request["executionTimeoutMinutes"] == 30 and request["jobDriver"][
        "sparkSubmit"
    ]["entryPoint"].endswith("job.py")
    assert s3.put_object.call_count == 5
    for call in s3.put_object.call_args_list[1:]:
        (record,) = json.loads(call.kwargs["Body"])["entries"]
        assert record["meta"]["content_length"] == 17 and record["url"].endswith(
            ".parquet"
        )
    sql = copy_statements(root)
    assert len(sql) == 4 and all(
        "MANIFEST FORMAT AS PARQUET" in q for q in sql.values()
    )
    try:
        submit(emr, s3, env, root, lambda _: None)
        raise AssertionError("Failed job published")
    except RuntimeError:
        assert not (root / "emr.json").exists()
        assert (
            emr.start_job_run.call_args.kwargs["clientToken"] == request["clientToken"]
        )
print("EMR request, polling, manifests, COPY, retries and failed job checks passed")
