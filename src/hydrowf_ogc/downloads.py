"""Download links for job results: presigned S3 GETs.

A run's outputs are s3://<bucket>/<key> objects in Argo's artifact repository, which only the cluster can
read: a .tgz, a file, or (a key ending in "/") a directory of files. A presigned URL is a plain HTTPS GET,
signed with the S3 keys and valid for `expires` seconds, so a client downloads the result without S3
credentials. A directory's files are listed (`list`) so each gets its own link.

Signing happens offline: no request reaches S3 for it. The signature covers the host, so the URL is
signed for `endpoint`, the address clients use (an ingress, or http://localhost:9000 behind a
port-forward on kind), not the in-cluster minio:9000 Argo writes to. Listing a directory is a real
request: it goes to `internal_endpoint` (the address this service reaches S3 at), or to `endpoint`.

pygeoapi config, under server.manager.connection:

    downloads:
      endpoint: https://s3.example.org   # or HYDROWF_S3_PUBLIC_ENDPOINT: what clients reach
      internal_endpoint: http://minio:9000   # or HYDROWF_S3_INTERNAL_ENDPOINT: for listing (default: endpoint)
      expires: 3600                      # seconds, at most 7 days (SigV4's limit)
      region: us-east-1

The keys come from HYDROWF_S3_ACCESS_KEY and HYDROWF_S3_SECRET_KEY, never from the config file;
a read-only key is enough (GetObject, and ListBucket for directories; a directory's manifest for its
STAC Item is read like a listing, `read`). Without `downloads`, no links
are signed.

The service builds ArgoManager once, at startup (hydrowf_ogc.app), and the manager checks the
section there: a broken one stops the service instead of failing every /ogc request. presigner()
caches the client per configuration.
"""
from __future__ import annotations

import os
import re
from functools import lru_cache

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

MAX_EXPIRES = 7 * 24 * 3600          # SigV4 rejects longer presigned URLs
MAX_LISTED = 1000                    # files listed (and linked) per directory output
# A results request waits on S3 for a listing and a manifest: a slow or unreachable S3 fails it quickly
# (the links still answer) instead of holding the request for botocore's 60 s x retries.
S3_TIMEOUTS = {"connect_timeout": 5, "read_timeout": 15, "retries": {"max_attempts": 2, "mode": "standard"}}
KEY_CHARS = re.compile(r"[A-Za-z0-9._/-]+")   # no {{ }}: Argo expands them in the artifact key it reads


def clean_key(key: str) -> bool:
    """A prefix match on the text means the same key to Argo and the store: plain characters only, and
    no empty, `.` or `..` part."""
    return bool(KEY_CHARS.fullmatch(key)) and all(
        part not in ("", ".", "..") for part in key.removesuffix("/").split("/"))


class TooLarge(ValueError):
    """An object over the size Presigner.read was given."""


def split_s3_url(url: str) -> tuple[str, str]:
    """s3://<bucket>/<key> -> (bucket, key). Plain text, not URL parsing: ArgoRuntime writes the key
    unquoted, so a "?" or "#" in it is part of the key, never a query that would change the object."""
    bucket, _, key = url.removeprefix("s3://").partition("/") if url.startswith("s3://") else ("", "", "")
    if not bucket or not key or any(c in bucket for c in "@:?#"):
        raise ValueError(f"{url!r} is not an s3://<bucket>/<key> URL")
    return bucket, key


class Presigner:
    def __init__(self, endpoint: str, access_key: str, secret_key: str,
                 expires: int = 3600, region: str = "us-east-1", internal_endpoint: str | None = None):
        if not 0 < expires <= MAX_EXPIRES:
            raise ValueError(f"expires must be 1..{MAX_EXPIRES} seconds, not {expires}")
        self.expires = expires

        def client(at: str):
            return boto3.session.Session().client(       # its own session: boto3's default isn't thread-safe
                "s3", endpoint_url=at, region_name=region,
                aws_access_key_id=access_key, aws_secret_access_key=secret_key,
                # path style (host/bucket/key): MinIO, RustFS and an ingress don't serve bucket subdomains
                config=Config(signature_version="s3v4", s3={"addressing_style": "path"}, **S3_TIMEOUTS),
            )
        self.client = client(endpoint)                   # signs links for the address clients use
        self.lister = client(internal_endpoint) if internal_endpoint else self.client

    @property
    def endpoint(self) -> str:
        """The S3 address clients use (what links are signed for)."""
        return self.client.meta.endpoint_url

    def exists(self, s3_url: str) -> bool:
        """Whether that exact object exists (a HEAD, internal endpoint). Errors other than not-found raise."""
        bucket, key = split_s3_url(s3_url)
        try:
            self.lister.head_object(Bucket=bucket, Key=key)
        except ClientError as err:
            if err.response.get("Error", {}).get("Code") in ("404", "NoSuchKey", "NotFound"):
                return False
            raise
        return True

    def list(self, s3_url: str, limit: int = MAX_LISTED) -> tuple[list[tuple[str, int]], bool]:
        """The files under a directory s3://<bucket>/<prefix>/ as (path below it, size), at most `limit`,
        and whether there were more."""
        bucket, prefix = split_s3_url(s3_url)
        prefix = prefix if prefix.endswith("/") else prefix + "/"
        found: list[tuple[str, int]] = []
        pages = self.lister.get_paginator("list_objects_v2").paginate(
            Bucket=bucket, Prefix=prefix, PaginationConfig={"MaxItems": limit + 1, "PageSize": min(limit + 1, 1000)})
        for page in pages:
            found += [(obj["Key"][len(prefix):], obj["Size"]) for obj in page.get("Contents", [])
                      if not obj["Key"].endswith("/")]      # a "folder" marker some tools write: not a file
        return found[:limit], len(found) > limit

    def read(self, s3_url: str, max_bytes: int) -> bytes:
        """The object's bytes, read like a listing (internal endpoint); TooLarge when it is over
        `max_bytes`. Only max_bytes + 1 bytes are asked for, so a huge object costs no more than that."""
        bucket, key = split_s3_url(s3_url)
        body = self.lister.get_object(Bucket=bucket, Key=key, Range=f"bytes=0-{max_bytes}")["Body"]
        try:
            data = body.read(max_bytes + 1)
        finally:
            body.close()
        if len(data) > max_bytes:
            raise TooLarge(f"{s3_url} is over {max_bytes} bytes")
        return data

    def url(self, s3_url: str) -> str:
        """A GET URL for the object, valid for `expires` seconds."""
        bucket, key = split_s3_url(s3_url)
        return self.client.generate_presigned_url(
            "get_object", Params={"Bucket": bucket, "Key": key}, ExpiresIn=self.expires)


@lru_cache(maxsize=None)
def presigner(endpoint: str, access_key: str, secret_key: str, expires: int, region: str,
              internal_endpoint: str | None = None) -> Presigner:
    """One Presigner (boto3 clients) per configuration."""
    return Presigner(endpoint, access_key, secret_key, expires=expires, region=region,
                     internal_endpoint=internal_endpoint)


def presigner_from(downloads: dict | None) -> Presigner | None:
    """The Presigner the manager config asks for, or None when it has no `downloads` section.
    An empty section is checked like any other: the endpoint can come from the environment."""
    if downloads is None:
        return None
    endpoint = os.environ.get("HYDROWF_S3_PUBLIC_ENDPOINT") or downloads.get("endpoint")
    access_key = os.environ.get("HYDROWF_S3_ACCESS_KEY")
    secret_key = os.environ.get("HYDROWF_S3_SECRET_KEY")
    if not (endpoint and access_key and secret_key):
        # A half-configured section is a deployment mistake: the manager is built at startup, so it fails there
        raise ValueError("downloads needs an endpoint, HYDROWF_S3_ACCESS_KEY and HYDROWF_S3_SECRET_KEY")
    internal = os.environ.get("HYDROWF_S3_INTERNAL_ENDPOINT") or downloads.get("internal_endpoint")
    return presigner(endpoint, access_key, secret_key,
                     int(downloads.get("expires", 3600)), downloads.get("region", "us-east-1"), internal)
