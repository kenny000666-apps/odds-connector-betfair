"""Offline tests for store SQL/shape (no real DB)."""

from store import EXCHANGE_CODE, SOURCE, FixtureWrite, LayOddsRow, StoreResult, resolve_exchange_id, store_all


class FakeCursor:
    def __init__(self, conn):
        self.conn = conn
        self._rows = []

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, sql, params=None):
        self.conn.executed.append((sql, params))
        self._rows = list(self.conn.rows)

    def executemany(self, sql, seq_of_params):
        self.conn.executed_many.append((sql, list(seq_of_params)))
        self.conn.rowcount = len(list(seq_of_params))

    def fetchone(self):
        return self._rows[0] if self._rows else None


class FakeConn:
    def __init__(self, rows=None):
        self.rows = rows or []
        self.executed = []
        self.executed_many = []
        self.commits = 0

    def cursor(self):
        return FakeCursor(self)

    def commit(self):
        self.commits += 1


class Matched:
    def __init__(self, selection_id, lay_odds, available_size):
        self.selection_id = selection_id
        self.lay_odds = lay_odds
        self.available_size = available_size


class Fixture:
    def __init__(self, event_id, event_name, matched_runners):
        self.event_id = event_id
        self.event_name = event_name
        self.matched_runners = matched_runners


def test_store_constants_use_betfair():
    assert EXCHANGE_CODE == "betfair"
    assert SOURCE == "betfair"
    assert LayOddsRow(selection_id=1, lay_odds=2.0, available_size=3.0).source == "betfair"


def test_resolve_exchange_id_uses_code_not_hardcoded_numeric_id():
    conn = FakeConn(rows=[(77,)])
    ex_id = resolve_exchange_id(conn, code="betfair")
    assert ex_id == 77
    sql, params = conn.executed[0]
    assert "FROM exchanges" in sql
    assert "code = %s" in sql
    assert "is_active = TRUE" in sql
    assert params == ("betfair",)


def test_resolve_exchange_id_raises_when_missing():
    conn = FakeConn(rows=[])
    try:
        resolve_exchange_id(conn, code="betfair")
        assert False, "expected ValueError"
    except ValueError as e:
        assert "betfair" in str(e)


def test_store_all_upserts_using_exchange_code_and_betfair_source():
    conn = FakeConn(rows=[(77,)])
    fixtures = [
        Fixture(10, "Fulham v Brentford", [Matched(501, 2.1, 120.0), Matched(503, 3.4, 80.0)]),
        Fixture(11, "No prices", []),
    ]

    result = store_all(conn, fixtures, exchange_code="betfair")

    assert isinstance(result, StoreResult)
    assert result.written == 2
    assert result.fixtures == 1
    assert result.skipped_fixtures == 1

    # first execute is exchange lookup
    assert conn.executed[0][1] == ("betfair",)

    assert len(conn.executed_many) == 1
    sql, rows = conn.executed_many[0]
    assert "INSERT INTO exchange_lay_odds" in sql
    assert "ON CONFLICT (selection_id, exchange_id) DO UPDATE" in sql
    assert "source = EXCLUDED.source" in sql
    assert rows == [
        (501, 77, 2.1, 120.0, "betfair"),
        (503, 77, 3.4, 80.0, "betfair"),
    ]
    assert conn.commits == 1
