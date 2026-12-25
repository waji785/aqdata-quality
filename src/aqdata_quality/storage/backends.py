"""Storage backend abstraction: local filesystem and optional S3."""
from __future__ import annotations

import os
from abc import ABC, abstractmethod
from pathlib import Path
from typing import Any, List, Optional


class StorageBackend(ABC):
    """Minimal byte-oriented storage protocol used by the data lake layer."""

    @abstractmethod
    def write_bytes(self, path: str, data: bytes) -> None:
        ...

    @abstractmethod
    def read_bytes(self, path: str) -> bytes:
        ...

    @abstractmethod
    def exists(self, path: str) -> bool:
        ...

    @abstractmethod
    def list(self, prefix: str = "") -> List[str]:
        ...

    @abstractmethod
    def delete(self, path: str) -> bool:
        ...


class LocalStorage(StorageBackend):
    """Local filesystem backend with atomic writes."""

    def __init__(self, root: str | Path):
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)

    def _path(self, rel: str) -> Path:
        rel = str(rel).replace("\\", "/").lstrip("/")
        p = (self.root / rel).resolve()
        root = self.root.resolve()
        if root != p and root not in p.parents:
            raise ValueError(f"path escapes storage root: {rel!r}")
        return p

    def write_bytes(self, path: str, data: bytes) -> None:
        p = self._path(path)
        p.parent.mkdir(parents=True, exist_ok=True)
        tmp = p.with_name(p.name + ".tmp")
        with open(tmp, "wb") as f:
            f.write(data)
        os.replace(tmp, p)

    def read_bytes(self, path: str) -> bytes:
        return self._path(path).read_bytes()

    def exists(self, path: str) -> bool:
        return self._path(path).exists()

    def list(self, prefix: str = "") -> List[str]:
        base = self._path(prefix) if prefix else self.root
        if not base.exists():
            return []
        if base.is_file():
            return [base.relative_to(self.root).as_posix()]
        files = [p for p in base.rglob("*") if p.is_file()]
        return sorted(p.relative_to(self.root).as_posix() for p in files)

    def delete(self, path: str) -> bool:
        p = self._path(path)
        if p.exists() and p.is_file():
            p.unlink()
            return True
        return False


class S3Storage(StorageBackend):
    """S3-compatible object storage backend.

    Uses a supplied botocore/boto3 client (useful for tests and custom
    endpoints) or lazily creates a boto3 S3 client when available.
    """

    def __init__(
        self,
        bucket: str,
        prefix: str = "",
        client: Optional[Any] = None,
        endpoint_url: Optional[str] = None,
        region_name: Optional[str] = None,
    ):
        if client is None:
            try:
                import boto3
            except ImportError as exc:  # pragma: no cover - optional dependency
                raise ImportError(
                    "boto3 is required for S3Storage; install with pip install boto3"
                ) from exc
            client = boto3.client("s3", endpoint_url=endpoint_url, region_name=region_name)
        self.bucket = bucket
        self.prefix = prefix.strip("/")
        self.client = client

    def _key(self, path: str) -> str:
        rel = str(path).replace("\\", "/").lstrip("/")
        return f"{self.prefix}/{rel}" if self.prefix else rel

    def write_bytes(self, path: str, data: bytes) -> None:
        self.client.put_object(Bucket=self.bucket, Key=self._key(path), Body=data)

    def read_bytes(self, path: str) -> bytes:
        resp = self.client.get_object(Bucket=self.bucket, Key=self._key(path))
        return resp["Body"].read()

    def exists(self, path: str) -> bool:
        try:
            self.client.head_object(Bucket=self.bucket, Key=self._key(path))
            return True
        except Exception:
            return False

    def list(self, prefix: str = "") -> List[str]:
        base = self._key(prefix) if prefix else (self.prefix + "/" if self.prefix else "")
        out: List[str] = []
        token: Optional[str] = None
        while True:
            kwargs = {"Bucket": self.bucket, "Prefix": base}
            if token:
                kwargs["ContinuationToken"] = token
            resp = self.client.list_objects_v2(**kwargs)
            for obj in resp.get("Contents", []) or []:
                key = obj["Key"]
                if self.prefix and key.startswith(self.prefix + "/"):
                    key = key[len(self.prefix) + 1:]
                if not key.endswith("/"):
                    out.append(key)
            if not resp.get("IsTruncated"):
                break
            token = resp.get("NextContinuationToken")
            if not token:
                break
        return sorted(out)

    def delete(self, path: str) -> bool:
        if not self.exists(path):
            return False
        self.client.delete_object(Bucket=self.bucket, Key=self._key(path))
        return True
