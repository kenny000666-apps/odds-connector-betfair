"""Event + runner matching against the portal DB.

This module is intentionally deterministic and conservative:
- normalise names (lowercase, strip punctuation, collapse whitespace)
- match event by normalised name OR parsed home/away team pair
- require kickoff within ±15 minutes
- map runners to portal 1X2 selections by role (Home/Draw/Away)

It never creates events or selections.
"""

from __future__ import annotations

import logging
import re
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Optional

from typing import Any

try:
    import psycopg
except Exception:  # pragma: no cover - allows unit tests without DB driver installed
    psycopg = Any  # type: ignore[assignment]

from betfair_client import RunnerLayPrice

logger = logging.getLogger("odds_connector_betfair.matcher")

START_TOLERANCE_MINUTES = 15
PORTAL_1X2_MARKET = "1x2"

_VERSUS_RE = re.compile(r"\b(?:vs|v)\b", flags=re.UNICODE)
_DRAW_TOKENS = {"draw", "the draw", "tie", "x"}


@dataclass(frozen=True)
class PortalEvent:
    id: int
    external_id: str
    name: str
    start_time: Optional[datetime]
    normalised_name: str
    home_team: str | None
    away_team: str | None


@dataclass(frozen=True)
class PortalSelection:
    id: int
    name: str
    market: str
    normalised_name: str


@dataclass(frozen=True)
class MatchedRunner:
    selection_id: int
    event_id: int
    event_name: str
    selection_name: str
    lay_odds: float
    available_size: float


@dataclass(frozen=True)
class MatchResult:
    event_id: int
    event_name: str
    event_start: str
    portal_event: Optional[PortalEvent]
    matched_runners: list[MatchedRunner]
    unmatched_runners: list[str]
    rejection_reason: Optional[str] = None


def normalise_name(name: str) -> str:
    name = (name or "").lower()
    name = re.sub(r"[^\w\s]|_", " ", name, flags=re.UNICODE)
    name = re.sub(r"\s+", " ", name).strip()
    return name


def normalise_event_name(name: str) -> str:
    norm = normalise_name(name)
    norm = _VERSUS_RE.sub("v", norm)
    return re.sub(r"\s+", " ", norm).strip()


def parse_event_teams(name: str) -> tuple[str, str] | None:
    raw = str(name or "").strip()
    if not raw:
        return None

    versus = re.split(r"\s+(?:vs?\.?|VS?\.?)\s+", raw)
    if len(versus) == 2:
        home, away = normalise_name(versus[0]), normalise_name(versus[1])
        if home and away and home != away:
            return (home, away)
        return None

    dashed = re.split(r"\s+-\s+", raw)
    if len(dashed) == 2:
        home, away = normalise_name(dashed[0]), normalise_name(dashed[1])
        if home and away and home != away:
            return (home, away)
    return None


def is_draw_runner(name: str) -> bool:
    return normalise_name(name) in _DRAW_TOKENS


def parse_iso_utc(value: str) -> Optional[datetime]:
    if not value:
        return None
    try:
        dt = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _as_utc(dt: datetime | None) -> datetime | None:
    if dt is None:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def load_candidate_events(conn: Any) -> list[PortalEvent]:
    sql = """
        SELECT id, external_id, name, start_time
        FROM events
        WHERE status = 'upcoming'
        ORDER BY start_time
    """
    with conn.cursor() as cur:
        cur.execute(sql)
        rows = cur.fetchall()

    events: list[PortalEvent] = []
    for row in rows:
        # psycopg default row is tuple
        event_id, external_id, name, start_time = row
        start = _as_utc(start_time)
        name_s = str(name)
        teams = parse_event_teams(name_s)
        events.append(
            PortalEvent(
                id=int(event_id),
                external_id=str(external_id),
                name=name_s,
                start_time=start,
                normalised_name=normalise_event_name(name_s),
                home_team=teams[0] if teams else None,
                away_team=teams[1] if teams else None,
            )
        )
    return events


def load_selections_for_event(
    conn: Any,
    event_id: int,
    *,
    market: str = PORTAL_1X2_MARKET,
) -> list[PortalSelection]:
    sql = """
        SELECT id, name, market
        FROM selections
        WHERE event_id = %s
    """
    params: list = [event_id]
    if market:
        sql += " AND market = %s"
        params.append(market)

    with conn.cursor() as cur:
        cur.execute(sql, tuple(params))
        rows = cur.fetchall()

    return [
        PortalSelection(
            id=int(row[0]),
            name=str(row[1]),
            market=str(row[2]),
            normalised_name=normalise_name(str(row[1])),
        )
        for row in rows
    ]


def match_event(
    betfair_event_name: str,
    betfair_start_iso: str,
    candidates: list[PortalEvent],
    *,
    tolerance_minutes: int = START_TOLERANCE_MINUTES,
) -> Optional[PortalEvent]:
    norm = normalise_event_name(betfair_event_name)
    teams = parse_event_teams(betfair_event_name)
    start = parse_iso_utc(betfair_start_iso)
    if start is None:
        return None

    tolerance = timedelta(minutes=tolerance_minutes)
    matches: list[PortalEvent] = []
    for candidate in candidates:
        if candidate.start_time is None:
            continue
        delta = abs(candidate.start_time - start)
        if delta > tolerance:
            continue
        same_name = norm == candidate.normalised_name
        same_teams = teams is not None and teams == (candidate.home_team, candidate.away_team)
        if same_name or same_teams:
            matches.append(candidate)

    if len(matches) == 1:
        return matches[0]
    if len(matches) > 1:
        logger.warning(
            "Ambiguous portal event match for Betfair '%s' @ %s (%s candidates)",
            betfair_event_name,
            betfair_start_iso,
            len(matches),
        )
    return None


def _find_selection_by_normalised_name(
    selections: list[PortalSelection],
    target: str,
) -> PortalSelection | None:
    target_norm = normalise_name(target)
    matches = [s for s in selections if s.normalised_name == target_norm]
    if len(matches) == 1:
        return matches[0]
    return None


def _resolve_portal_role_selection(
    selections: list[PortalSelection],
    *,
    role: str,
) -> PortalSelection | None:
    role_norm = normalise_name(role)
    matches = [s for s in selections if s.normalised_name == role_norm]
    if len(matches) == 1:
        return matches[0]
    return None


def match_runners(
    betfair_runners: list[RunnerLayPrice],
    portal_event: PortalEvent,
    conn: Any,
) -> tuple[list[MatchedRunner], list[str], Optional[str]]:
    """Match Betfair runners onto portal 1X2 selections by role.

    Returns (matched, unmatched_runner_names, rejection_reason).
    """
    selections = load_selections_for_event(conn, portal_event.id, market=PORTAL_1X2_MARKET)
    if not selections:
        return [], [r.runner_name for r in betfair_runners], "no portal 1x2 selections"

    teams = (portal_event.home_team, portal_event.away_team)
    if not teams[0] or not teams[1]:
        teams = parse_event_teams(portal_event.name)
    if not teams:
        return [], [r.runner_name for r in betfair_runners], "portal event name is not parseable as home/away"

    home_team, away_team = teams
    matched: list[MatchedRunner] = []
    unmatched: list[str] = []
    used_selection_ids: set[int] = set()

    for runner in betfair_runners:
        runner_norm = normalise_name(runner.runner_name)
        role: str | None = None
        if is_draw_runner(runner.runner_name):
            role = "Draw"
        elif runner_norm == home_team:
            role = "Home"
        elif runner_norm == away_team:
            role = "Away"

        selection: PortalSelection | None = None
        if role is not None:
            selection = _resolve_portal_role_selection(selections, role=role)

        # Conservative fallback: exact normalised name match to selection name.
        if selection is None:
            selection = _find_selection_by_normalised_name(selections, runner.runner_name)

        if selection is None:
            unmatched.append(runner.runner_name)
            continue
        if selection.id in used_selection_ids:
            unmatched.append(runner.runner_name)
            continue

        used_selection_ids.add(selection.id)
        matched.append(
            MatchedRunner(
                selection_id=selection.id,
                event_id=portal_event.id,
                event_name=portal_event.name,
                selection_name=selection.name,
                lay_odds=float(runner.lay_odds),
                available_size=float(runner.available_size),
            )
        )

    reason = None
    if unmatched:
        reason = f"unmatched runners: {sorted(set(unmatched))}"
    return matched, sorted(set(unmatched)), reason


def group_runners_by_event(runners: list[RunnerLayPrice]) -> dict[str, list[RunnerLayPrice]]:
    grouped: dict[str, list[RunnerLayPrice]] = {}
    for runner in runners:
        key = runner.event_id or f"{runner.event_name}|{runner.event_start}"
        grouped.setdefault(key, []).append(runner)
    return grouped


def match_all(
    runners: list[RunnerLayPrice],
    conn: Any,
) -> list[MatchResult]:
    """Match all Betfair runner lay prices onto portal events/selections."""
    candidates = load_candidate_events(conn)
    results: list[MatchResult] = []

    for event_key, event_runners in group_runners_by_event(runners).items():
        first = event_runners[0]
        portal_event = match_event(first.event_name, first.event_start, candidates)
        if portal_event is None:
            results.append(
                MatchResult(
                    event_id=0,
                    event_name=first.event_name,
                    event_start=first.event_start,
                    portal_event=None,
                    matched_runners=[],
                    unmatched_runners=sorted({r.runner_name for r in event_runners}),
                    rejection_reason="no unique portal event match (name/start)",
                )
            )
            logger.warning(
                "No portal event match for Betfair event '%s' start=%s (key=%s)",
                first.event_name,
                first.event_start,
                event_key,
            )
            continue

        matched, unmatched, reason = match_runners(event_runners, portal_event, conn)
        results.append(
            MatchResult(
                event_id=portal_event.id,
                event_name=portal_event.name,
                event_start=first.event_start,
                portal_event=portal_event,
                matched_runners=matched,
                unmatched_runners=unmatched,
                rejection_reason=reason,
            )
        )

    return results
