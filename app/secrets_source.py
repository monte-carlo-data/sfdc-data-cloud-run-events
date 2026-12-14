"""Load a JSON secret from AWS Secrets Manager or a local file. Values are never logged."""

import json


def load_secret(arn: str | None, path: str | None, region: str | None = None) -> dict:
    if arn:
        import boto3
        from botocore.config import Config as BotoConfig

        client = boto3.client(
            "secretsmanager",
            region_name=region or _region_from_arn(arn),
            config=BotoConfig(connect_timeout=5, read_timeout=10, retries={"max_attempts": 2}),
        )
        raw = client.get_secret_value(SecretId=arn)["SecretString"]
    elif path:
        with open(path) as f:
            raw = f.read()
    else:
        raise ValueError("no secret source configured")
    data = json.loads(raw)
    if not isinstance(data, dict):
        raise TypeError("secret must be a JSON object")
    return data


def _region_from_arn(arn: str) -> str | None:
    parts = arn.split(":")
    return parts[3] if len(parts) > 3 and parts[3] else None
