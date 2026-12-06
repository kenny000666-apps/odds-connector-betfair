"""Offline tests for Betfair matching logic (no DB, no network)."""

from datetime import datetime, timezone

from betfair_client import RunnerLayPrice
from matcher import (
    PortalEvent,
    match_event,
    match_runners,
    normalise_event_name,
    parse_event_teams,
)


class FakeCursor:
    def __init__(self, conn):
        self.conn = conn
        self._rows = []

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, sql, params=None):
        self.conn.last_sql = sql
        self.conn.last_params = params
        if "FROM selections" in sql:
            event_id = params[0]
            self._rows = list(self.conn.selections_by_event.get(event_id, []))
        elif "FROM events" in sql:
            self._rows = list(self.conn.events_rows)
        else:
            self._rows = []

    def fetchall(self):
        return list(self._rows)


class FakeConn:
    def __init__(self, selections_by_event, events_rows=None):
        self.selections_by_event = selections_by_event
        self.events_rows = events_rows or []
        self.last_sql = None
        self.last_params = None

    def cursor(self):
        return FakeCursor(self)


def _portal_event():
    return PortalEvent(
        id=55,
        external_id="eng/pl/fulham-v-brentford/winner",
        name="Fulham v Brentford",
        start_time=datetime(2026, 12, 6, 15, 0, tzinfo=timezone.utc),
        normalised_name=normalise_event_name("Fulham v Brentford"),
        home_team="fulham",
        away_team="brentford",
    )


def test_normalise_event_name_canonicalises_vs_and_punctuation():
    assert normalise_event_name("Fulham v Brentford") == "fulham v brentford"
    assert normalise_event_name("Fulham vs. Brentford!") == "fulham v brentford"
    assert normalise_event_name("FC Bayern München vs Paderborn") == "fc bayern münchen v paderborn"


def test_parse_event_teams():
    assert parse_event_teams("Fulham v Brentford") == ("fulham", "brentford")
    assert parse_event_teams("Fulham vs Brentford") == ("fulham", "brentford")
    assert parse_event_teams("Fulham - Brentford") == ("fulham", "brentford")
    assert parse_event_teams("Nonsense") is None


def test_match_event_by_name_and_start_within_15_minutes():
    candidates = [_portal_event()]
    matched = match_event("Fulham vs Brentford", "2026-12-06T15:10:00Z", candidates)
    assert matched is not None
    assert matched.id == 55


def test_match_event_rejects_outside_15_minute_window():
    candidates = [_portal_event()]
    assert match_event("Fulham v Brentford", "2026-12-06T15:16:00Z", candidates) is None


def test_match_event_rejects_different_teams_same_time():
    candidates = [_portal_event()]
    assert match_event("Chelsea v Arsenal", "2026-12-06T15:00:00Z", candidates) is None


def test_match_event_rejects_ambiguous_candidates():
    candidates = [
        _portal_event(),
        PortalEvent(
            id=56,
            external_id="eng/pl/fulham-v-brentford-2/winner",
            name="Fulham v Brentford",
            start_time=datetime(2026, 12, 6, 15, 5, tzinfo=timezone.utc),
            normalised_name=normalise_event_name("Fulham v Brentford"),
            home_team="fulham",
            away_team="brentford",
        ),
    ]
    assert match_event("Fulham v Brentford", "2026-12-06T15:00:00Z", candidates) is None


def test_match_runners_maps_home_away_draw_to_portal_1x2_roles():
    conn = FakeConn(
        {
            55: [
                (501, "Home", "1x2"),
                (502, "Draw", "1x2"),
                (503, "Away", "1x2"),
            ]
        }
    )
    runners = [
        RunnerLayPrice("1.234", "99", "Fulham v Brentford", "2026-12-06T15:00:00Z", "Match Odds", "Fulham", 111, 2.10, 120.0),
        RunnerLayPrice("1.234", "99", "Fulham v Brentford", "2026-12-06T15:00:00Z", "Match Odds", "Brentford", 222, 3.40, 80.0),
        RunnerLayPrice("1.234", "99", "Fulham v Brentford", "2026-12-06T15:00:00Z", "Match Odds", "The Draw", 333, 3.60, 60.0),
    ]

    matched, unmatched, reason = match_runners(runners, _portal_event(), conn)

    assert unmatched == []
    assert reason is None
    by_sel = {r.selection_id: r for r in matched}
    assert by_sel[501].selection_name == "Home"
    assert by_sel[501].lay_odds == 2.10
    assert by_sel[503].selection_name == "Away"
    assert by_sel[503].lay_odds == 3.40
    assert by_sel[502].selection_name == "Draw"


def test_match_runners_rejects_unmatched_runner_without_writing_it():
    conn = FakeConn(
        {
            55: [
                (501, "Home", "1x2"),
                (502, "Draw", "1x2"),
                (503, "Away", "1x2"),
            ]
        }
    )
    runners = [
        RunnerLayPrice("1.234", "99", "Fulham v Brentford", "2026-12-06T15:00:00Z", "Match Odds", "Fulham", 111, 2.10, 120.0),
        RunnerLayPrice("1.234", "99", "Fulham v Brentford", "2026-12-06T15:00:00Z", "Match Odds", "Leeds", 999, 5.0, 10.0),
    ]

    matched, unmatched, reason = match_runners(runners, _portal_event(), conn)

    assert [m.selection_id for m in matched] == [501]
    assert unmatched == ["Leeds"]
    assert reason is not None
    assert "Leeds" in reason


def test_match_runners_rejects_when_no_1x2_selections():
    conn = FakeConn({55: []})
    runners = [
        RunnerLayPrice("1.234", "99", "Fulham v Brentford", "2026-12-06T15:00:00Z", "Match Odds", "Fulham", 111, 2.10, 120.0),
    ]
    matched, unmatched, reason = match_runners(runners, _portal_event(), conn)
    assert matched == []
    assert unmatched == ["Fulham"]
    assert reason == "no portal 1x2 selections"
