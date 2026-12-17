"""Where raw files go: local disk (dev) or S3. Both use the same keys, so data/raw mirrors the bucket.

Key layout, partitioned by the tournament's start date (UTC):

    startgg/tournament_date=2026-11-07/_manifest.json
    startgg/tournament_date=2026-11-07/tournament=<slug>/tournament.json
    startgg/tournament_date=2026-11-07/tournament=<slug>/event_id=<id>/entrants.json
                                                                     /sets.json
                                                                     /phases.json

Why it looks like this:
- "name=value" folders are the Hive partition convention. Snowflake, DuckDB and Athena can
  read the value back out of the path, and you can load one date without scanning the whole bucket.
- Keys contain no run timestamp, so pulling the same event twice overwrites the same objects
  instead of creating duplicates. That's what makes re-runs safe. Turn on S3 versioning to
  keep the history of overwritten files.
- The date is UTC. A Wednesday 8pm US-Eastern weekly lands in Thursday's partition. That's fine:
  the partition is only for storage; dbt works out local dates from the tournament's timezone.
"""

from __future__ import annotations

import json
import os
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any, Protocol

ROOT = "startgg"


def tournament_date(start_at: int | None) -> date:
    if not start_at:
        raise ValueError("Tournament has no startAt; can't choose a date partition")
    return datetime.fromtimestamp(start_at, timezone.utc).date()


def partition_prefix(day: date) -> str:
    return f"{ROOT}/tournament_date={day.isoformat()}/"


def tournament_prefix(day: date, slug: str) -> str:
    return f"{partition_prefix(day)}tournament={slug}/"


def event_prefix(day: date, slug: str, event_id: int) -> str:
    return f"{tournament_prefix(day, slug)}event_id={event_id}/"


def manifest_key(day: date) -> str:
    return f"{partition_prefix(day)}_manifest.json"


class Storage(Protocol):
    def write_json(self, key: str, obj: Any) -> None: ...
    def read_bytes(self, key: str) -> bytes: ...
    def exists(self, key: str) -> bool: ...
    def list_keys(self, prefix: str) -> list[str]: ...
    def delete_keys(self, keys: list[str]) -> None: ...
    def describe(self, key: str) -> str: ...


def _dumps(obj: Any) -> bytes:
    return json.dumps(obj, indent=2, ensure_ascii=False).encode("utf-8")


class LocalStorage:
    def __init__(self, root: Path):
        self.root = Path(root)

    def write_json(self, key: str, obj: Any) -> None:
        path = self.root / key
        path.parent.mkdir(parents=True, exist_ok=True)
        # Write to a temp file, then rename. The rename is atomic, so a crash mid-write
        # never leaves a half-written JSON file behind.
        tmp = path.with_suffix(path.suffix + ".tmp")
        tmp.write_bytes(_dumps(obj))
        os.replace(tmp, path)

    def read_bytes(self, key: str) -> bytes:
        return (self.root / key).read_bytes()

    def exists(self, key: str) -> bool:
        return (self.root / key).is_file()

    def list_keys(self, prefix: str) -> list[str]:
        base = self.root / prefix
        if not base.is_dir():
            return []
        return sorted(p.relative_to(self.root).as_posix() for p in base.rglob("*") if p.is_file())

    def delete_keys(self, keys: list[str]) -> None:
        for key in keys:
            path = self.root / key
            path.unlink(missing_ok=True)
            # Remove folders left empty, so the local tree mirrors S3 (which has no real folders).
            parent = path.parent
            while parent != self.root and parent.is_dir() and not any(parent.iterdir()):
                parent.rmdir()
                parent = parent.parent

    def describe(self, key: str) -> str:
        return str(self.root / key)


class S3Storage:
    """S3 via a boto3 client. The DAG builds the client from an Airflow connection, so this
    module doesn't depend on Airflow and can be tested on its own."""

    def __init__(self, client: Any, bucket: str, prefix: str = "raw"):
        self.client = client
        self.bucket = bucket
        self.prefix = prefix.strip("/") + "/" if prefix else ""

    def _full(self, key: str) -> str:
        return self.prefix + key

    def write_json(self, key: str, obj: Any) -> None:
        # A single PUT replaces the whole object, so readers never see a partial file.
        self.client.put_object(Bucket=self.bucket, Key=self._full(key), Body=_dumps(obj),
                               ContentType="application/json")

    def read_bytes(self, key: str) -> bytes:
        return self.client.get_object(Bucket=self.bucket, Key=self._full(key))["Body"].read()

    def exists(self, key: str) -> bool:
        resp = self.client.list_objects_v2(Bucket=self.bucket, Prefix=self._full(key), MaxKeys=1)
        return any(o["Key"] == self._full(key) for o in resp.get("Contents", []))

    def list_keys(self, prefix: str) -> list[str]:
        keys = []
        # list_objects_v2 returns at most 1000 keys per call; the paginator follows the pages.
        for page in self.client.get_paginator("list_objects_v2").paginate(
                Bucket=self.bucket, Prefix=self._full(prefix)):
            keys += [o["Key"][len(self.prefix):] for o in page.get("Contents", [])]
        return sorted(keys)

    def delete_keys(self, keys: list[str]) -> None:
        for i in range(0, len(keys), 1000):  # delete_objects takes at most 1000 keys per call
            batch = [{"Key": self._full(k)} for k in keys[i:i + 1000]]
            self.client.delete_objects(Bucket=self.bucket, Delete={"Objects": batch, "Quiet": True})

    def describe(self, key: str) -> str:
        return f"s3://{self.bucket}/{self._full(key)}"


def finalize_partition(storage: Storage, day: date, written: list[str], manifest: dict[str, Any]) -> list[str]:
    """Write the partition's manifest, then delete anything in the partition this run didn't write.

    This makes the partition match what start.gg says *now*, e.g. an event that was deleted
    or fell below the entrant minimum since the last run disappears. Call it only after every
    extract succeeded, or it would delete files that a failed extract simply didn't re-write.
    """
    keep = set(written) | {manifest_key(day)}
    stale = [k for k in storage.list_keys(partition_prefix(day)) if k not in keep]
    storage.write_json(manifest_key(day), {**manifest, "files": sorted(written), "deleted_stale": stale})
    storage.delete_keys(stale)
    return stale
