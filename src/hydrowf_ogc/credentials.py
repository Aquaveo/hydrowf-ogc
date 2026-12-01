"""Read keys for a job's outputs: short-lived, read-only, scoped to the job's output keys.

Cloud-native outputs are read in place (range requests), not downloaded. A presigned URL covers one
object, so a Zarr store or a folder of Parquet files needs S3 keys instead: S3 STS AssumeRole with a
session policy that allows GetObject on the job's outputs and ListBucket under them, nothing else
(hydrowf-core docs/design/formats-and-data-inputs.md, Part D).

The parent of those keys is a read-only identity, never the bucket's admin key, so a session can only
ever narrow it:
- kind (RustFS): a read-only user, its keys in HYDROWF_S3_READER_ACCESS_KEY / HYDROWF_S3_READER_SECRET_KEY
  (hydrowf-deploy local/s3-reader.sh);
- EKS (AWS S3): no keys here; boto3 takes the pod's IAM role (EKS Pod Identity or IRSA), which may assume
  `role_arn`, a role that may only read the bucket.

pygeoapi config, under server.manager.connection:

    credentials:
      role_arn: arn:aws:iam::123456789012:role/hydrowf-reader   # RustFS takes any ARN
      sts_endpoint: http://minio:9000      # or HYDROWF_STS_ENDPOINT; omitted on AWS (the regional STS)
      endpoint: https://s3.example.org     # the S3 address clients use (default: downloads' endpoint)
      duration: 900                        # seconds: 15 minutes (STS's minimum; role chaining caps it at 3600)
      region: us-east-1                    # the bucket's region; readers pass it (sessions can't look it up)
      steps:                               # read keys for steps that read in place (stepkeys.py, Part D.4)
        vendor_url: http://hydrowf-ogc.hydrowf.svc:8001/step-keys   # what step pods reach (internal port)
        init_image: curlimages/curl@sha256:...                       # any image with curl, pinned
        s3_endpoint: http://minio.argo.svc:9000                      # what step pods reach S3 at

Without the section, the credentials route answers 404.
"""
from __future__ import annotations

import json
import logging
import os
import re

import boto3
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError

DURATION = 900
MAX_POLICY = 2048                  # characters: AWS STS's limit for a packed inline session policy
SESSION_NAME = re.compile(r"[^\w+=,.@-]", re.ASCII)   # characters STS refuses in a session name


class IssuerUnavailable(Exception):
    """STS can't be reached, or refuses (e.g. a role the service may not assume): keys can't be issued now."""


def policy_fits(bucket: str, keys: list[str]) -> bool:
    """Whether STS takes the session policy for `keys` (checked when a job is submitted, so a step that
    reads too many keys fails then, not when it starts)."""
    return len(json.dumps(session_policy(bucket, keys), separators=(",", ":"))) <= MAX_POLICY


def session_policy(bucket: str, keys: list[str]) -> dict:
    """Read-only access to `keys` in `bucket`: a key ending in "/" is a folder (everything under it), any
    other key one object. ListBucket only under those keys, so the keys can't list other jobs. A key with
    * or ? would widen the policy (they are wildcards in it): ValueError."""
    if any("*" in key or "?" in key for key in keys):
        raise ValueError("an output key holds a policy wildcard (* or ?)")
    objects = [f"arn:aws:s3:::{bucket}/{key}*" if key.endswith("/") else f"arn:aws:s3:::{bucket}/{key}"
               for key in keys]
    prefixes = [f"{key}*" if key.endswith("/") else key for key in keys]
    return {"Version": "2012-10-17", "Statement": [
        {"Effect": "Allow", "Action": ["s3:GetObject"], "Resource": objects},
        {"Effect": "Allow", "Action": ["s3:ListBucket"], "Resource": [f"arn:aws:s3:::{bucket}"],
         "Condition": {"StringLike": {"s3:prefix": prefixes}}},
    ]}


def upload_policy(bucket: str, prefix: str) -> dict:
    """Write access to one upload, `prefix` (ending in "/"): PutObject (multipart included), GetObject, and
    aborting or listing its own multipart parts under it; ListBucket only under it. No DeleteObject, and no
    other key: a published copy (data/, platform/) is out of reach (hydrowf-core design user-data.md 5, 10)."""
    if not prefix.endswith("/") or "*" in prefix or "?" in prefix:
        raise ValueError(f"an upload prefix ends in / and holds no policy wildcard: {prefix!r}")
    return {"Version": "2012-10-17", "Statement": [
        {"Effect": "Allow", "Action": ["s3:PutObject", "s3:GetObject", "s3:AbortMultipartUpload",
                                       "s3:ListMultipartUploadParts"],
         "Resource": [f"arn:aws:s3:::{bucket}/{prefix}*"]},
        {"Effect": "Allow", "Action": ["s3:ListBucket"], "Resource": [f"arn:aws:s3:::{bucket}"],
         "Condition": {"StringLike": {"s3:prefix": [f"{prefix}*"]}}},
    ]}


class Vendor:
    def __init__(self, sts, role_arn: str, duration: int = DURATION, region: str = "us-east-1",
                 endpoint: str | None = None):
        if not 900 <= duration <= 3600:
            raise ValueError(f"credentials: duration {duration!r} is not 900 to 3600 seconds")
        self.sts, self.role_arn, self.duration, self.region, self.endpoint = sts, role_arn, duration, region, endpoint

    def issue(self, bucket: str, keys: list[str], session: str, seconds: int | None = None) -> dict:
        """Keys that may read `keys` in `bucket` for `seconds` (default: `duration`). ValueError when the policy
        is over STS's size limit (too many outputs); IssuerUnavailable when STS can't be reached or refuses."""
        if len(json.dumps(session_policy(bucket, keys), separators=(",", ":"))) > MAX_POLICY:
            raise ValueError(f"{len(keys)} outputs need a session policy over {MAX_POLICY} characters")
        return self.issue_policy(session_policy(bucket, keys), session, seconds)

    def issue_policy(self, policy: dict, session: str, seconds: int | None = None) -> dict:
        """Keys of this vendor's role narrowed by the session `policy`, for `seconds` (default: `duration`).
        ValueError for a policy over STS's limit; IssuerUnavailable when STS can't be reached or refuses."""
        seconds = self.duration if seconds is None else seconds
        if not 900 <= seconds <= 3600:
            raise ValueError(f"{seconds} seconds is not 900 to 3600")
        packed = json.dumps(policy, separators=(",", ":"))
        if len(packed) > MAX_POLICY:
            raise ValueError(f"a session policy over {MAX_POLICY} characters")
        try:
            found = self.sts.assume_role(RoleArn=self.role_arn, RoleSessionName=SESSION_NAME.sub("-", session)[:64],
                                         Policy=packed, DurationSeconds=seconds)["Credentials"]
        except (BotoCoreError, ClientError) as err:
            raise IssuerUnavailable(str(err)) from err
        return {"access_key_id": found["AccessKeyId"], "secret_access_key": found["SecretAccessKey"],
                "session_token": found["SessionToken"], "expiration": found["Expiration"].isoformat()}


def vendor_from(section: object) -> Vendor | None:
    """The Vendor the manager config asks for; None without a `credentials` section. ValueError for a
    section that isn't one, at startup."""
    if section is None:
        return None
    return vendor_of("credentials", section, {"role_arn", "sts_endpoint", "endpoint", "duration", "region", "steps"},
                     "HYDROWF_S3_READER")


def keys_from(env: str, what: str) -> dict:
    """boto3 keyword arguments for the identity in <env>_ACCESS_KEY / <env>_SECRET_KEY (kind's RustFS user);
    {} without them (EKS: the pod's role, boto3's default chain). Half a key fails at startup."""
    access, secret = os.environ.get(f"{env}_ACCESS_KEY"), os.environ.get(f"{env}_SECRET_KEY")
    if bool(access) != bool(secret):
        raise ValueError(f"{what}: {env}_ACCESS_KEY and {env}_SECRET_KEY go together")
    return {"aws_access_key_id": access, "aws_secret_access_key": secret} if access else {}


def vendor_of(what: str, section: object, fields: set[str], env: str) -> Vendor:
    """A Vendor for the config section `what` (its keys in `fields`), whose parent identity is <env>'s keys or
    the pod's role. ValueError for a section that isn't one, at startup."""
    if not isinstance(section, dict) or not set(section) <= fields:
        raise ValueError(f"{what}: {section!r} is not {{{', '.join(sorted(fields))}}}")
    for name in ("sts_endpoint", "endpoint", "region"):
        if section.get(name) is not None and not isinstance(section[name], str):
            raise ValueError(f"{what}: {name} {section[name]!r} is not text")
    role_arn = section.get("role_arn")
    if not isinstance(role_arn, str) or not role_arn.startswith("arn:"):
        raise ValueError(f"{what}: role_arn is an ARN (RustFS takes any, e.g. arn:aws:iam::0:role/x)")
    duration = section.get("duration", DURATION)
    if isinstance(duration, bool) or not isinstance(duration, int):
        raise ValueError(f"{what}: duration {duration!r} is not a whole number of seconds")
    keys = keys_from(env, what)
    quiet_botocore()
    sts = boto3.session.Session().client(
        "sts", endpoint_url=os.environ.get("HYDROWF_STS_ENDPOINT") or section.get("sts_endpoint"),
        region_name=section.get("region") or "us-east-1",
        config=Config(connect_timeout=5, read_timeout=15, retries={"total_max_attempts": 2}), **keys)
    return Vendor(sts, role_arn, duration, section.get("region") or "us-east-1", section.get("endpoint"))


def quiet_botocore() -> None:
    """botocore logs whole responses at DEBUG, STS's keys included: never let it, whatever the service's level."""
    botocore_log = logging.getLogger("botocore")
    botocore_log.setLevel(max(botocore_log.getEffectiveLevel(), logging.INFO))
