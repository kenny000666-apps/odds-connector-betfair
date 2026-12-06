"""Transactional upsert of lay prices into the portal's ``exchange_lay_odds`` table.

Responsibilities
----------------
* Resolve ``exchange_id`` for ``code='betfair'`` from ``exchanges``.
* Upsert one row per matched runner: INSERT ... ON CONFLICT (selection_id, exchange_id).
* Transactional per fixture: one fixture commits together.
* Never creates events or selections — only writes ``exchange_lay_odds``.

``source`` is always ``'betfair'``.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Iterable

from typing import Any

try:
    import psycopg
except Exception:  # pragma: no cover - allows unit tests without DB driver installed
    psycopg = Any  # type: ignore[assignment]

logger = logging.getLogger("odds_connector_betfair.store")

EXCHANGE_CODE = "betfair"
SOURCE = "betfair"


@dataclass(frozen=True)
class LayOddsRow:
    selection_id: int
    lay_odds: float
    available_size: float
    source: str = SOURCE


@dataclass(frozen=True)
class FixtureWrite:
    event_id: int
    event_name: str
    rows: list[LayOddsRow]


@dataclass(frozen=True)
class StoreResult:
    written: int
    fixtures: int
    skipped_fixtures: int


def resolve_exchange_id(conn: Any, *, code: str = EXCHANGE_CODE) -> int:
    with conn.cursor() as cur:
        cur.execute(
            "SELECT id FROM exchanges WHERE code = %s AND is_active = TRUE",
            (code,),
        )
        row = cur.fetchone()
    if row is None:
        raise ValueError(f"exchange code {code!r} is not registered/active in exchanges table")
    return int(row[0])


def upsert_fixture(conn: Any, exchange_id: int, fixture: FixtureWrite) -> int:
    if not fixture.rows:
        logger.debug("Fixture %s '%s': no rows to write", fixture.event_id, fixture.event_name)
        return 0

    rows = [
        (r.selection_id, exchange_id, r.lay_odds, r.available_size, r.source)
        for r in fixture.rows
    ]

    with conn.cursor() as cur:
        cur.executemany(
            """
            INSERT INTO exchange_lay_odds
                (selection_id, exchange_id, lay_odds, available_size, source, updated_at)
            VALUES (%s, %s, %s, %s, %s, NOW())
            ON CONFLICT (selection_id, exchange_id) DO UPDATE SET
                lay_odds = EXCLUDED.lay_odds,
                available_size = EXCLUDED.available_size,
                source = EXCLUDED.source,
                updated_at = NOW()
            """,
            rows,
        )
    conn.commit()
    logger.info(
        "Fixture %s '%s': upserted %s lay price(s)",
        fixture.event_id,
        fixture.event_name,
        len(rows),
    )
    return len(rows)


def store_all(conn: Any, matched: Iterable, *, exchange_code: str = EXCHANGE_CODE) -> StoreResult:
    """Store every matched runner, transactional per fixture.

    ``matched`` items must expose ``event_id``, ``event_name`` and
    ``matched_runners`` (each with selection_id/lay_odds/available_size).
    """
    exchange_id = resolve_exchange_id(conn, code=exchange_code)

    written = 0
    fixtures = 0
    skipped = 0

    for fixture in matched:
        rows = [
            LayOddsRow(
                selection_id=int(r.selection_id),
                lay_odds=float(r.lay_odds),
                available_size=float(r.available_size),
            )
            for r in fixture.matched_runners
        ]
        fw = FixtureWrite(
            event_id=int(fixture.event_id),
            event_name=str(fixture.event_name),
            rows=rows,
        )
        if not fw.rows:
            skipped += 1
            continue
        written += upsert_fixture(conn, exchange_id, fw)
        fixtures += 1

    return StoreResult(written=written, fixtures=fixtures, skipped_fixtures=skipped)
