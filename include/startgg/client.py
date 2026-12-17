"""A small start.gg GraphQL client that handles the three things that bite in practice:

1. Rate limits: start.gg allows an average of 80 requests per 60 seconds per token.
   We throttle ourselves *before* sending (cheaper than being rejected), and still back off
   and retry if the API says "Rate limit exceeded".
2. Query complexity: at most 1000 objects per response. On that error, paginate() halves
   perPage and carries on instead of crashing.
3. Pagination: list fields return one page at a time plus pageInfo { total totalPages };
   paginate() walks every page and returns all nodes.

GraphQL quirk worth knowing: errors often come back with HTTP 200, so checking the status
code isn't enough. We also inspect the JSON body.
"""

from __future__ import annotations

import logging
import math
import os
import time
from collections import deque
from typing import Any

import requests

log = logging.getLogger(__name__)

API_URL = "https://api.start.gg/gql/alpha"


class StartGGError(RuntimeError):
    """The API returned an error we can't recover from by retrying."""


class QueryComplexityError(StartGGError):
    """Response would exceed 1000 objects. Ask for fewer items per page."""


class RateLimiter:
    """Sliding window: allow at most `max_calls` in any `period` seconds.

    We keep the timestamps of recent calls. When the window is full, sleep until the
    oldest call falls out of it.
    """

    def __init__(self, max_calls: int, period: float, clock=time.monotonic, sleep=time.sleep):
        self.max_calls = max_calls
        self.period = period
        self._calls: deque[float] = deque()
        self._clock = clock
        self._sleep = sleep

    def wait(self) -> None:
        now = self._clock()
        while self._calls and now - self._calls[0] >= self.period:
            self._calls.popleft()
        if len(self._calls) >= self.max_calls:
            delay = self.period - (now - self._calls[0])
            log.info("Throttling: %d requests in the last %.0fs, sleeping %.1fs",
                     len(self._calls), self.period, delay)
            self._sleep(delay)
            self._calls.popleft()
        self._calls.append(self._clock())


class StartGGClient:
    def __init__(
        self,
        token: str | None = None,
        *,
        # 70, not 80: headroom for clock drift and for other scripts sharing the token.
        max_calls_per_minute: int = 70,
        max_retries: int = 5,
        timeout: float = 30,
        session: requests.Session | None = None,
        sleep=time.sleep,
    ):
        token = token or os.environ.get("STARTGG_API_TOKEN")
        if not token:
            raise StartGGError(
                "No API token. Set STARTGG_API_TOKEN in .env "
                "(create one at https://start.gg/admin/profile/developer)."
            )
        self.session = session or requests.Session()
        self.session.headers.update({
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
        })
        self.limiter = RateLimiter(max_calls_per_minute, 60.0, sleep=sleep)
        self.max_retries = max_retries
        self.timeout = timeout
        self._sleep = sleep
        self.request_count = 0

    # --- single request ---------------------------------------------------------------

    def execute(self, query: str, variables: dict[str, Any] | None = None) -> dict[str, Any]:
        """Send one query and return its `data`. Retries transient failures with backoff."""
        payload = {"query": query, "variables": variables or {}}

        for attempt in range(self.max_retries + 1):
            self.limiter.wait()
            self.request_count += 1
            retry_reason = None
            try:
                resp = self.session.post(API_URL, json=payload, timeout=self.timeout)
            except (requests.ConnectionError, requests.Timeout) as exc:
                retry_reason = f"network error: {exc}"
            else:
                body = _json_or_none(resp)
                message = (body or {}).get("message") or ""

                if resp.status_code == 429 or "rate limit" in message.lower():
                    retry_reason = "rate limited"
                elif resp.status_code >= 500:
                    retry_reason = f"server error HTTP {resp.status_code}"
                elif "complexity" in message.lower():
                    raise QueryComplexityError(message)
                # start.gg answers a bad token with HTTP 400 "Invalid authentication token",
                # not the usual 401, so check the message too.
                elif resp.status_code in (401, 403) or "authentication" in message.lower():
                    raise StartGGError(f"HTTP {resp.status_code}: token missing, invalid or expired. {message}")
                elif resp.status_code != 200 or body is None:
                    raise StartGGError(f"HTTP {resp.status_code}: {resp.text[:500]}")
                elif body.get("success") is False:
                    raise StartGGError(f"API error: {message or body}")
                elif body.get("errors"):
                    # Standard GraphQL errors, e.g. a misspelled field or a bad variable type.
                    raise StartGGError(f"GraphQL errors: {body['errors']}")
                else:
                    return body["data"]

            if attempt == self.max_retries:
                raise StartGGError(f"Giving up after {self.max_retries + 1} attempts ({retry_reason})")
            # Exponential backoff: 5s, 10s, 20s, 40s, then capped at 60s. Gives the rate-limit
            # window time to clear instead of hammering the API.
            delay = min(5 * 2 ** attempt, 60)
            log.warning("Attempt %d failed (%s); retrying in %ds", attempt + 1, retry_reason, delay)
            self._sleep(delay)

        raise AssertionError("unreachable")

    # --- pagination ---------------------------------------------------------------------

    def paginate(
        self,
        query: str,
        variables: dict[str, Any],
        path: tuple[str, ...],
        per_page: int = 50,
        min_per_page: int = 1,
    ) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        """Fetch every page of a connection and return (nodes, info).

        `path` says where the connection lives in the response, e.g. ("event", "sets")
        for data.event.sets. The query must take $page and $perPage variables and select
        pageInfo { total totalPages } and nodes { ... }.
        """
        nodes: list[dict[str, Any]] = []
        seen_ids: set[Any] = set()
        page, total = 1, None

        while True:
            try:
                data = self.execute(query, {**variables, "page": page, "perPage": per_page})
            except QueryComplexityError:
                if per_page <= min_per_page:
                    raise
                # Halve the page size and keep going. Work out which page of the smaller
                # size comes next. If that overlaps items we already have, the seen_ids
                # dedupe below drops the repeats.
                per_page = max(per_page // 2, min_per_page)
                page = len(nodes) // per_page + 1
                log.warning("Query too complex; retrying with perPage=%d (page %d)", per_page, page)
                continue

            connection = _dig(data, path)
            if connection is None:
                raise StartGGError(f"Nothing at {'.'.join(path)}. Wrong id/slug? Response: {data}")

            if total is None:
                total = connection["pageInfo"]["total"] or 0
                if total > 10_000:
                    # start.gg is widely reported to stop serving pages past ~10,000 items.
                    # If this ever triggers, page per phase group instead of per event.
                    log.warning("%s has %d items; pages past ~10,000 may come back empty",
                                ".".join(path), total)
            total_pages = math.ceil(total / per_page) if total else 0

            batch = connection["nodes"] or []
            for node in batch:
                if node["id"] not in seen_ids:
                    seen_ids.add(node["id"])
                    nodes.append(node)

            log.info("%s page %d/%d (perPage=%d): %d nodes, %d/%d so far",
                     ".".join(path), page, total_pages, per_page, len(batch), len(nodes), total)

            # Stop when we've passed the last page. An empty batch is a safety net in case
            # `total` was wrong (it can drift while a live tournament is updating).
            if page >= total_pages or not batch:
                break
            page += 1

        if len(nodes) != total:
            log.warning("%s: expected %d nodes, got %d", ".".join(path), total, len(nodes))
        return nodes, {"total": total, "fetched": len(nodes), "final_per_page": per_page}


def _dig(data: dict[str, Any], path: tuple[str, ...]) -> Any:
    for key in path:
        if data is None:
            return None
        data = data.get(key)
    return data


def _json_or_none(resp: requests.Response) -> dict[str, Any] | None:
    try:
        body = resp.json()
    except ValueError:
        return None
    return body if isinstance(body, dict) else None
