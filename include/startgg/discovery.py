"""Find tournaments for one game in a time range and region, and choose which events to pull.

Shared by bulk.py (local, by hand) and the startgg_raw_to_s3 DAG.
"""

from __future__ import annotations

import logging
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta, timezone
from typing import Any

from include.startgg import queries
from include.startgg.client import StartGGClient

log = logging.getLogger(__name__)

SMASH_ULTIMATE = 1386  # start.gg videogame id; look up others with the `videogames` query
SINGLES = 1            # event.type: 1 = singles (1v1); doubles and other team events use other values

# start.gg's date filter only returns tournaments that START after afterDate AND END before
# beforeDate (found by testing; the docs don't say). A Sunday-night weekly that runs past
# midnight UTC would never fit inside a one-day window. So we search up to this much past the
# window's end and filter on startAt ourselves. Tournaments longer than this (online leagues)
# are missed.
MAX_TOURNAMENT_LENGTH = timedelta(days=7)


@dataclass(frozen=True)
class EventFilter:
    videogame_id: int = SMASH_ULTIMATE
    state: str | None = None          # US state code, e.g. "GA"
    country: str | None = None        # e.g. "US"
    min_entrants: int = 8             # tiny brackets say little about skill
    include_teams: bool = False
    include_online: bool = False

    def as_dict(self) -> dict[str, Any]:
        return asdict(self)


def _month_windows(start: datetime, end: datetime):
    """Split [start, end) at month boundaries. Searching a month at a time keeps each search
    well under the ~10,000-result paging limit start.gg is widely reported to have."""
    current = start
    while current < end:
        next_month = (current.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
                      + timedelta(days=32)).replace(day=1)
        yield current, min(next_month, end)
        current = next_month


def discover(client: StartGGClient, start: datetime, end: datetime, flt: EventFilter) -> list[dict[str, Any]]:
    """Tournaments whose startAt falls in [start, end) (UTC), each with its events for the game."""
    start, end = start.astimezone(timezone.utc), end.astimezone(timezone.utc)
    found: dict[int, dict[str, Any]] = {}
    for win_start, win_end in _month_windows(start, end):
        variables = {
            "videogameId": flt.videogame_id,
            "afterDate": int(win_start.timestamp()),
            "beforeDate": int((win_end + MAX_TOURNAMENT_LENGTH).timestamp()),
            "addrState": flt.state,
            "countryCode": flt.country,
        }
        nodes, _ = client.paginate(queries.TOURNAMENT_SEARCH, variables, ("tournaments",), per_page=50)
        for t in nodes:
            found[t["id"]] = t
    # The padded search also returns tournaments that start after the window. Keep only those
    # that *start* inside [start, end), so each tournament maps to exactly one date partition.
    lo, hi = int(start.timestamp()), int(end.timestamp())
    result = [t for t in found.values() if t["startAt"] and lo <= t["startAt"] < hi]
    log.info("Discovered %d tournaments starting in [%s, %s)", len(result), start, end)
    return sorted(result, key=lambda t: t["startAt"])


def _matches(e: dict[str, Any], flt: EventFilter) -> bool:
    return ((e["numEntrants"] or 0) >= flt.min_entrants
            and (flt.include_teams or e["type"] == SINGLES)
            and (flt.include_online or not e["isOnline"]))


def plan(tournaments: list[dict[str, Any]], flt: EventFilter) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Return (to_pull, not_completed).

    to_pull: one item per tournament with the ids of its events to pull.
    not_completed: events that pass the filters but aren't COMPLETED yet (still running, or
    never run). They're recorded so you can see what was left out, and re-run later.
    """
    to_pull, not_completed = [], []
    for t in tournaments:
        events = [e for e in t["events"] or [] if _matches(e, flt)]
        done = [e for e in events if e["state"] == "COMPLETED"]
        not_completed += [{"tournament": t["slug"], "event_id": e["id"], "name": e["name"], "state": e["state"]}
                          for e in events if e["state"] != "COMPLETED"]
        if done:
            to_pull.append({
                "tournament_id": t["id"],
                "slug": t["slug"].removeprefix("tournament/"),
                "name": t["name"],
                "start_at": t["startAt"],
                "events": [{"id": e["id"], "name": e["name"], "num_entrants": e["numEntrants"]} for e in done],
            })
    return to_pull, not_completed
