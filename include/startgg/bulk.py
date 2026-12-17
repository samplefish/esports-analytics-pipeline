"""Bulk pull to local disk, by hand: find every tournament for one game (default Smash
Ultimate) in a date range and region, then pull each matching event with extract.py.

This is for local exploration. The scheduled path is the startgg_raw_to_s3 DAG, which uses
the same discovery and file layout but writes to S3 one date partition at a time.

Always dry-run first. It lists what would be pulled and estimates how long it takes:

    docker compose exec airflow-scheduler python -m include.startgg.bulk --state GA --after 2026-11-01 --dry-run
    docker compose exec airflow-scheduler python -m include.startgg.bulk --state GA --after 2026-11-01

Safe to stop (Ctrl+C) and re-run: events that were already pulled are skipped, so a re-run
resumes where the last one stopped. Use --refresh to pull them again anyway.

Which events count (all configurable): the chosen game, state COMPLETED, at least
--min-entrants entrants, singles only unless --include-teams, offline only unless --include-online.
"""

from __future__ import annotations

import argparse
import logging
import math
import os
import sys
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

from include.startgg.client import StartGGClient
from include.startgg.discovery import SMASH_ULTIMATE, EventFilter, discover, plan
from include.startgg.extract import extract_tournament
from include.startgg.storage import LocalStorage, event_prefix, tournament_date

log = logging.getLogger(__name__)


def estimate_requests(num_entrants: int) -> int:
    """Rough request count for one event: entrants pages + set pages (a double-elimination
    bracket has about 2 sets per entrant) + phases, pools and pool standings."""
    pools = max(1, num_entrants // 48)
    return math.ceil(num_entrants / 50) + math.ceil(2 * num_entrants / 40) + 2 + 2 * pools


def _utc(d: date) -> datetime:
    return datetime(d.year, d.month, d.day, tzinfo=timezone.utc)


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--after", type=date.fromisoformat, required=True, help="start date, YYYY-MM-DD (UTC)")
    parser.add_argument("--before", type=date.fromisoformat, default=date.today(),
                        help="end date, exclusive, YYYY-MM-DD (default: today)")
    parser.add_argument("--state", help="US state code, e.g. GA. Omit for every state")
    parser.add_argument("--country", help="country code, e.g. US")
    parser.add_argument("--videogame-id", type=int, default=SMASH_ULTIMATE, help="default 1386 = Smash Ultimate")
    parser.add_argument("--min-entrants", type=int, default=8)
    parser.add_argument("--include-teams", action="store_true", help="also pull doubles/team events")
    parser.add_argument("--include-online", action="store_true", help="also pull online events")
    parser.add_argument("--max-events", type=int, help="stop after pulling this many events (for test runs)")
    parser.add_argument("--refresh", action="store_true", help="re-pull events that are already on disk")
    parser.add_argument("--dry-run", action="store_true", help="list what would be pulled, then exit")
    parser.add_argument("--out", type=Path, default=Path(os.environ.get("LOCAL_RAW_DIR", "data/raw")),
                        help="output root (default: $LOCAL_RAW_DIR)")
    args = parser.parse_args(argv)
    if args.after >= args.before:
        parser.error("--after must be earlier than --before")

    logging.basicConfig(level=logging.INFO, stream=sys.stdout, datefmt="%H:%M:%S",
                        format="%(asctime)s %(levelname)-7s %(name)s: %(message)s")
    storage = LocalStorage(args.out)
    client = StartGGClient()
    flt = EventFilter(args.videogame_id, args.state, args.country, args.min_entrants,
                      args.include_teams, args.include_online)

    # 1. Discover and plan.
    tournaments = discover(client, _utc(args.after), _utc(args.before), flt)
    to_pull, not_completed = plan(tournaments, flt)

    # 2. Skip events already on disk (phases.json is written last, so it marks a complete event).
    skipped = 0
    todo: list[tuple[dict[str, Any], list[dict[str, Any]]]] = []
    for t in to_pull:
        day = tournament_date(t["start_at"])
        events = [e for e in t["events"]
                  if args.refresh or not storage.exists(event_prefix(day, t["slug"], e["id"]) + "phases.json")]
        skipped += len(t["events"]) - len(events)
        if events:
            todo.append((t, events))
    if args.max_events:
        trimmed, count = [], 0
        for t, events in todo:
            if count >= args.max_events:
                break
            trimmed.append((t, events[: args.max_events - count]))
            count += len(trimmed[-1][1])
        todo = trimmed

    n_events = sum(len(evs) for _, evs in todo)
    est = sum(1 + sum(estimate_requests(e["num_entrants"] or 0) for e in evs) for _, evs in todo)
    rate = client.limiter.max_calls
    print(f"\nFound {len(tournaments)} tournaments. Plan: {n_events} events in {len(todo)} tournaments"
          f" ({skipped} already pulled, skipped; {len(not_completed)} not completed on start.gg, left out).")
    print(f"Estimated ~{est} requests, ~{math.ceil(est / rate)} min at {rate} requests/min.\n")

    if args.dry_run:
        for t, evs in todo:
            day = tournament_date(t["start_at"])
            for e in evs:
                print(f"  {day}  {e['num_entrants']:>4}  {t['name'][:45]:<45}  {e['name'][:30]}  (event {e['id']})")
        print("\nRe-run without --dry-run to pull.")
        return

    # 3. Pull. A tournament that fails is logged and skipped; the next re-run retries it.
    failures: list[str] = []
    for i, (t, evs) in enumerate(todo, 1):
        log.info("[%d/%d] %s: %d event(s)", i, len(todo), t["slug"], len(evs))
        try:
            extract_tournament(client, t["slug"], storage, [e["id"] for e in evs])
        except KeyboardInterrupt:
            log.warning("Stopped by user. Re-run the same command to resume.")
            break
        except Exception as exc:  # noqa: BLE001: one bad tournament shouldn't stop the run
            log.error("Failed %s: %s", t["slug"], exc)
            failures.append(t["slug"])

    print(f"\nDone. {client.request_count} API requests. {len(failures)} failed tournament(s).")
    if failures:
        print("Failed (re-run the same command to retry):\n  " + "\n  ".join(failures))


if __name__ == "__main__":
    main()
