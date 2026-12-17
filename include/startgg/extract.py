"""Pull one tournament's events, entrants (players) and sets from start.gg into raw JSON files.

Run by hand inside the Airflow container (it has the token and the right packages):

    docker compose exec airflow-scheduler python -m include.startgg.extract genesis-10 --list-events
    docker compose exec airflow-scheduler python -m include.startgg.extract genesis-10 --event-id 1234567

Output goes to data/raw locally, or S3 from the DAG. Both use the same keys (see storage.py):

    startgg/tournament_date=<YYYY-MM-DD>/tournament=<slug>/
        tournament.json               tournament + its event list
        event_id=<id>/entrants.json   entrants -> participants -> player
        event_id=<id>/sets.json       every set (match) in the event
        event_id=<id>/phases.json     phases -> pools/rooms -> each entrant's placement
                                      (the only results for race/FFA formats, which have no sets)

Pulling the same event again overwrites its files. Nothing is duplicated.

The files keep the API's shape. All flattening and cleaning happens later in dbt.
This is the "raw layer": you can always rebuild everything downstream from it.
Each file wraps the records in {"_meta": ..., "data": ...}. The metadata records where
the data came from and when, which helps when debugging a bad number months later.
"""

from __future__ import annotations

import argparse
import logging
import os
import re
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from include.startgg import queries
from include.startgg.client import StartGGClient, StartGGError
from include.startgg.storage import LocalStorage, Storage, event_prefix, tournament_date, tournament_prefix

log = logging.getLogger(__name__)


def normalize_slug(value: str) -> str:
    """Accept 'genesis-10', 'tournament/genesis-10' or a full start.gg URL; return 'genesis-10'."""
    match = re.search(r"tournament/([^/?#]+)", value)
    return match.group(1) if match else value.strip("/")


def extract_tournament(
    client: StartGGClient,
    slug: str,
    storage: Storage,
    event_ids: list[int] | None = None,
    entrants_per_page: int = 50,
    sets_per_page: int = 40,
) -> list[str]:
    """Fetch the tournament and the chosen events (default: all). Returns the keys written."""
    extracted_at = datetime.now(timezone.utc)
    requests_before = client.request_count  # the client may be shared across tournaments (bulk.py)
    written: list[str] = []

    def write(key: str, meta: dict[str, Any], data: Any) -> None:
        storage.write_json(key, {"_meta": meta, "data": data})
        written.append(key)
        log.info("Wrote %s (%d records)", storage.describe(key), len(data) if isinstance(data, list) else 1)

    tournament = client.execute(queries.TOURNAMENT_EVENTS, {"slug": slug})["tournament"]
    if tournament is None:
        raise StartGGError(f"Tournament '{slug}' not found. Check the slug in its start.gg URL.")
    day = tournament_date(tournament["startAt"])
    events = tournament["events"] or []
    log.info("Tournament %r: %d events", tournament["name"], len(events))

    if event_ids:
        wanted = set(event_ids)
        unknown = wanted - {e["id"] for e in events}
        if unknown:
            raise StartGGError(f"Event id(s) {sorted(unknown)} are not in tournament {slug}. Use --list-events.")
        events = [e for e in events if e["id"] in wanted]

    meta = {"source": "start.gg", "tournament_slug": slug, "extracted_at": extracted_at.isoformat()}
    write(tournament_prefix(day, slug) + "tournament.json", {**meta, "query": "TournamentEvents"}, tournament)

    for event in events:
        log.info("Event %s: %s (%s entrants)", event["id"], event["name"], event["numEntrants"])
        event_meta = {**meta, "event_id": event["id"]}
        prefix = event_prefix(day, slug, event["id"])

        entrants, info = client.paginate(
            queries.EVENT_ENTRANTS, {"eventId": event["id"]}, ("event", "entrants"), entrants_per_page)
        write(prefix + "entrants.json", {**event_meta, "query": "EventEntrants", **info}, entrants)

        sets, info = client.paginate(
            queries.EVENT_SETS, {"eventId": event["id"]}, ("event", "sets"), sets_per_page)
        write(prefix + "sets.json", {**event_meta, "query": "EventSets", **info}, sets)

        # phases.json is written last on purpose: if it exists, the whole event made it to
        # storage. bulk.py uses it to decide which events it can skip.
        phases = extract_phases(client, event["id"])
        write(prefix + "phases.json",
               {**event_meta, "query": "EventPhases + PhaseGroups + PhaseGroupStandings"}, phases)

    log.info("Done %s: %d API requests, %d files", slug, client.request_count - requests_before, len(written))
    return written


def extract_phases(client: StartGGClient, event_id: int) -> list[dict[str, Any]]:
    """Phases -> phase groups -> standings, nested into one list.

    This is the only place results show up for CUSTOM_SCHEDULE phases (race rooms / mogis),
    which have no sets. For normal brackets it adds each entrant's placement in its pool.
    Costs one request per phase group (more for groups over 50 entrants).
    """
    phases = client.execute(queries.EVENT_PHASES, {"eventId": event_id})["event"]["phases"] or []
    for phase in phases:
        groups, _ = client.paginate(queries.PHASE_GROUPS, {"phaseId": phase["id"]}, ("phase", "phaseGroups"))
        for group in groups:
            group["standings"], _ = client.paginate(
                queries.PHASE_GROUP_STANDINGS, {"phaseGroupId": group["id"]}, ("phaseGroup", "standings"))
        phase["phaseGroups"] = groups
    return phases


def list_events(client: StartGGClient, slug: str) -> None:
    tournament = client.execute(queries.TOURNAMENT_EVENTS, {"slug": slug})["tournament"]
    if tournament is None:
        raise StartGGError(f"Tournament '{slug}' not found.")
    print(f"{tournament['name']}  (tournament id {tournament['id']})\n")
    print(f"{'event id':>10}  {'entrants':>8}  {'state':<10}  name")
    for e in tournament["events"] or []:
        print(f"{e['id']:>10}  {e['numEntrants'] or 0:>8}  {e['state'] or '':<10}  {e['name']}")


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("tournament", help="slug or URL, e.g. genesis-10 or https://www.start.gg/tournament/genesis-10")
    parser.add_argument("--list-events", action="store_true", help="print the events and their ids, then exit")
    parser.add_argument("--event-id", type=int, action="append", dest="event_ids",
                        help="only pull this event (repeatable). Default: every event")
    parser.add_argument("--out", type=Path, default=Path(os.environ.get("LOCAL_RAW_DIR", "data/raw")),
                        help="output root (default: $LOCAL_RAW_DIR, i.e. data/raw)")
    parser.add_argument("--entrants-per-page", type=int, default=50)
    parser.add_argument("--sets-per-page", type=int, default=40)
    parser.add_argument("-v", "--verbose", action="store_true", help="debug logging, including HTTP")
    args = parser.parse_args(argv)

    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)-7s %(name)s: %(message)s",
        datefmt="%H:%M:%S",
        stream=sys.stdout,
    )

    client = StartGGClient()
    slug = normalize_slug(args.tournament)
    try:
        if args.list_events:
            list_events(client, slug)
        else:
            extract_tournament(client, slug, LocalStorage(args.out), args.event_ids,
                               args.entrants_per_page, args.sets_per_page)
    except StartGGError as exc:
        raise SystemExit(f"Error: {exc}") from exc


if __name__ == "__main__":
    main()
