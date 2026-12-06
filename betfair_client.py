"""Betfair Betting + Exchange Stream API client (transport/filtering only).

This module wraps ``betfairlightweight`` (MIT, betcode-org/betfair). It does
not copy code from other repos.

Responsibilities
----------------
* Build an authenticated Betfair API client from runtime-only config.
* Discover upcoming football Match Odds markets via ``listMarketCatalogue``
  with bounded filters (football event type, MATCH_ODDS, open markets,
  bounded future time window).
* Build an Exchange Stream subscription for the discovered market IDs,
  respecting Delayed App Key limits (<=200 markets, <=2 connections).
* Extract best lay prices from Betfair market books / stream cache objects.

It never talks to the portal DB and never logs secrets.
"""

from __future__ import annotations

import logging
import os
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterable, Optional

import betfairlightweight
from betfairlightweight import filters

logger = logging.getLogger("odds_connector_betfair.client")

FOOTBALL_EVENT_TYPE_ID = "1"
MATCH_ODDS_MARKET_TYPE = "MATCH_ODDS"
EXCHANGE_CODE = "betfair"
SOURCE = "betfair"

# Delayed App Key documented limits.
DELAYED_MAX_MARKETS = 200
DELAYED_MAX_CONNECTIONS = 2

DEFAULT_HORIZON_HOURS = 48
DEFAULT_MAX_MARKETS = 200
DEFAULT_STREAM_CONFLATE_MS = 1000
DEFAULT_STREAM_HEARTBEAT_MS = 5000
DEFAULT_LADDER_LEVELS = 3


class BetfairConfigError(ValueError):
    """Raised when required runtime config is missing or invalid."""


@dataclass(frozen=True)
class BetfairConfig:
    username: str
    password: str
    app_key: str
    certs: str
    cert_files: tuple[str, str] | str | None
    locale: str | None
    horizon_hours: int = DEFAULT_HORIZON_HOURS
    max_markets: int = DEFAULT_MAX_MARKETS
    stream_conflate_ms: int = DEFAULT_STREAM_CONFLATE_MS
    stream_heartbeat_ms: int = DEFAULT_STREAM_HEARTBEAT_MS
    dry_run: bool = False


@dataclass(frozen=True)
class MarketSelection:
    """A Betfair market catalogue selection used for matching."""

    market_id: str
    event_id: str
    event_name: str
    event_start: str
    market_name: str
    runner_name: str
    runner_selection_id: int
    runner_handicap: float


@dataclass(frozen=True)
class RunnerLayPrice:
    """Best usable lay price for one runner in one Betfair market."""

    market_id: str
    event_id: str
    event_name: str
    event_start: str
    market_name: str
    runner_name: str
    selection_id: int
    lay_odds: float
    available_size: float


def _clean(value: str | None) -> str:
    return (value or "").strip()


def _resolve_certs() -> tuple[str, str | None, tuple[str, str] | None]:
    """Resolve certificate location from env.

    Supports:
    - BETFAIR_CERTS_DIR: directory containing client-2048.crt/.key (or .pem names
      accepted by betfairlightweight) passed as ``certs``.
    - BETFAIR_CERT_FILE + BETFAIR_KEY_FILE: explicit cert/key file paths passed
      as ``cert_files``.
    - BETFAIR_PEM_FILE: single combined PEM passed as ``cert_files`` string.
    """
    certs_dir = _clean(os.getenv("BETFAIR_CERTS_DIR"))
    cert_file = _clean(os.getenv("BETFAIR_CERT_FILE"))
    key_file = _clean(os.getenv("BETFAIR_KEY_FILE"))
    pem_file = _clean(os.getenv("BETFAIR_PEM_FILE"))

    if certs_dir:
        path = Path(certs_dir)
        if not path.is_dir():
            raise BetfairConfigError("BETFAIR_CERTS_DIR does not exist or is not a directory")
        return str(path), None, None

    if pem_file:
        path = Path(pem_file)
        if not path.is_file():
            raise BetfairConfigError("BETFAIR_PEM_FILE does not exist")
        return "", pem_file, None

    if cert_file or key_file:
        if not (cert_file and key_file):
            raise BetfairConfigError("BETFAIR_CERT_FILE and BETFAIR_KEY_FILE must both be set")
        cert_path = Path(cert_file)
        key_path = Path(key_file)
        if not cert_path.is_file() or not key_path.is_file():
            raise BetfairConfigError("BETFAIR_CERT_FILE/BETFAIR_KEY_FILE do not exist")
        return "", None, (cert_file, key_file)

    raise BetfairConfigError(
        "Betfair certificate login requires BETFAIR_CERTS_DIR, BETFAIR_PEM_FILE, "
        "or BETFAIR_CERT_FILE+BETFAIR_KEY_FILE"
    )


def load_config_from_env() -> BetfairConfig:
    """Load and validate runtime config from environment.

    Secrets are read but never returned in logs/errors beyond presence checks.
    """
    username = _clean(os.getenv("BETFAIR_USERNAME"))
    password = os.getenv("BETFAIR_PASSWORD") or ""
    app_key = _clean(os.getenv("BETFAIR_APP_KEY"))

    missing = [
        name
        for name, value in (
            ("BETFAIR_USERNAME", username),
            ("BETFAIR_PASSWORD", password),
            ("BETFAIR_APP_KEY", app_key),
        )
        if not value
    ]
    if missing:
        raise BetfairConfigError(f"Missing required Betfair config: {', '.join(missing)}")

    certs, pem_file, cert_files = _resolve_certs()

    horizon_hours = int(os.getenv("BETFAIR_HORIZON_HOURS", str(DEFAULT_HORIZON_HOURS)))
    if horizon_hours <= 0:
        raise BetfairConfigError("BETFAIR_HORIZON_HOURS must be > 0")

    max_markets = int(os.getenv("BETFAIR_MAX_MARKETS", str(DEFAULT_MAX_MARKETS)))
    if max_markets <= 0:
        raise BetfairConfigError("BETFAIR_MAX_MARKETS must be > 0")
    if max_markets > DELAYED_MAX_MARKETS:
        logger.warning(
            "BETFAIR_MAX_MARKETS=%s exceeds delayed-key limit %s; clamping",
            max_markets,
            DELAYED_MAX_MARKETS,
        )
        max_markets = DELAYED_MAX_MARKETS

    stream_conflate_ms = int(os.getenv("BETFAIR_STREAM_CONFLATE_MS", str(DEFAULT_STREAM_CONFLATE_MS)))
    stream_heartbeat_ms = int(os.getenv("BETFAIR_STREAM_HEARTBEAT_MS", str(DEFAULT_STREAM_HEARTBEAT_MS)))
    dry_run = os.getenv("BETFAIR_DRY_RUN", "0") == "1"
    locale = _clean(os.getenv("BETFAIR_LOCALE")) or None

    # betfairlightweight accepts certs dir path; when cert_files/pem are used,
    # pass them via cert_files and keep certs as '/certs' only if a dir was given.
    cert_files_arg: tuple[str, str] | str | None = None
    if pem_file:
        # Single combined PEM file (cert + key).
        cert_files_arg = pem_file
        certs_arg = ""
    elif cert_files:
        cert_files_arg = cert_files
        certs_arg = ""
    else:
        certs_arg = certs

    return BetfairConfig(
        username=username,
        password=password,
        app_key=app_key,
        certs=certs_arg,
        cert_files=cert_files_arg,
        locale=locale,
        horizon_hours=horizon_hours,
        max_markets=max_markets,
        stream_conflate_ms=stream_conflate_ms,
        stream_heartbeat_ms=stream_heartbeat_ms,
        dry_run=dry_run,
    )


def build_client(config: BetfairConfig) -> betfairlightweight.APIClient:
    """Build a betfairlightweight API client. Does not log secrets."""
    # For single PEM file, betfairlightweight expects cert_files as a string path
    # in some versions and (cert,key) tuple in others; handle both via attribute.
    cert_files: Any = config.cert_files
    pem_file = _clean(os.getenv("BETFAIR_PEM_FILE"))
    if pem_file and not config.cert_files and not config.certs:
        cert_files = pem_file

    return betfairlightweight.APIClient(
        username=config.username,
        password=config.password,
        app_key=config.app_key,
        certs=config.certs or None,
        cert_files=cert_files,
        locale=config.locale,
    )


def login_client(client: betfairlightweight.APIClient) -> None:
    """Perform certificate login. Raises on failure."""
    client.login()
    logger.info("Betfair certificate login succeeded (session active)")


def logout_client(client: betfairlightweight.APIClient) -> None:
    try:
        client.logout()
    except Exception:  # noqa: BLE001 - best effort
        logger.debug("Betfair logout failed (ignored)")


def build_market_catalogue_filter(
    *,
    now: datetime | None = None,
    horizon_hours: int = DEFAULT_HORIZON_HOURS,
    event_type_ids: list[str] | None = None,
    market_type_codes: list[str] | None = None,
) -> dict:
    """Build a bounded listMarketCatalogue filter for football Match Odds."""
    now = now or datetime.now(timezone.utc)
    if now.tzinfo is None:
        now = now.replace(tzinfo=timezone.utc)
    now = now.astimezone(timezone.utc)
    end = now + timedelta(hours=horizon_hours)

    return filters.market_filter(
        event_type_ids=event_type_ids or [FOOTBALL_EVENT_TYPE_ID],
        market_type_codes=market_type_codes or [MATCH_ODDS_MARKET_TYPE],
        market_start_time=filters.time_range(from_=now, to=end),
    )


def list_match_odds_markets(
    client: betfairlightweight.APIClient,
    *,
    now: datetime | None = None,
    horizon_hours: int = DEFAULT_HORIZON_HOURS,
    max_markets: int = DEFAULT_MAX_MARKETS,
) -> list[Any]:
    """Discover upcoming football Match Odds markets.

    Uses ``listMarketCatalogue`` (Betting API) with bounded filters.
    Returns at most ``max_markets`` catalogues (clamped to delayed-key limit).
    """
    max_markets = min(max(1, int(max_markets)), DELAYED_MAX_MARKETS)
    market_filter = build_market_catalogue_filter(now=now, horizon_hours=horizon_hours)

    # Betfair allows max_results up to 1000; we still clamp to our safe bound.
    catalogues = client.betting.list_market_catalogue(
        filter=market_filter,
        market_projection=[
            "EVENT",
            "COMPETITION",
            "MARKET_START_TIME",
            "RUNNER_DESCRIPTION",
            "MARKET_DESCRIPTION",
        ],
        sort="FIRST_TO_START",
        max_results=max_markets,
    )
    logger.info(
        "Discovered %s football MATCH_ODDS market catalogue(s) within %sh horizon (max=%s)",
        len(catalogues or []),
        horizon_hours,
        max_markets,
    )
    return list(catalogues or [])


def flatten_catalogue_runners(catalogues: Iterable[Any]) -> list[MarketSelection]:
    """Flatten market catalogues into per-runner selection metadata."""
    selections: list[MarketSelection] = []
    for cat in catalogues:
        market_id = str(getattr(cat, "market_id", "") or "")
        event = getattr(cat, "event", None)
        event_id = str(getattr(event, "id", "") or "") if event else ""
        event_name = str(getattr(event, "name", "") or getattr(cat, "market_name", "") or "")
        start = getattr(event, "open_date", None) or getattr(cat, "market_start_time", None)
        if isinstance(start, datetime):
            if start.tzinfo is None:
                start = start.replace(tzinfo=timezone.utc)
            event_start = start.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")
        else:
            event_start = str(start or "")
        market_name = str(getattr(cat, "market_name", "") or "")

        for runner in getattr(cat, "runners", None) or []:
            name = str(getattr(runner, "runner_name", "") or "")
            selection_id = getattr(runner, "selection_id", None)
            handicap = getattr(runner, "handicap", 0.0) or 0.0
            if not market_id or selection_id is None or not name:
                continue
            selections.append(
                MarketSelection(
                    market_id=market_id,
                    event_id=event_id,
                    event_name=event_name,
                    event_start=event_start,
                    market_name=market_name,
                    runner_name=name,
                    runner_selection_id=int(selection_id),
                    runner_handicap=float(handicap),
                )
            )
    return selections


def build_market_book_filter(market_ids: list[str]) -> dict:
    """Build a market subscription filter for Exchange Stream."""
    return filters.streaming_market_filter(market_ids=market_ids)


def build_market_data_filter(*, ladder_levels: int = DEFAULT_LADDER_LEVELS) -> dict:
    """Build a data filter requesting best-lay/back offers only.

    Delayed App Key provides 3 price levels; we request EX_BEST_OFFERS with
    ladder depth 3 (configurable, clamped) to avoid over-requesting.
    """
    levels = min(max(1, int(ladder_levels)), 3)
    return filters.streaming_market_data_filter(
        fields=["EX_BEST_OFFERS", "EX_MARKET_DEF"],
        ladder_levels=levels,
    )


def best_lay_from_runner_book(runner_book: Any) -> tuple[float, float] | None:
    """Return (lay_odds, available_size) for best usable lay, else None.

    Uses the stream cache's serialised available-to-lay representation where
    possible. ``serialise_available_to_lay()`` already prefers the
    EX_BEST_OFFERS/available ladder fields. We pick the lowest lay price
    (best for a layer) with positive size.
    """
    # Ensure serialised view exists; stream cache populates on update.
    if getattr(runner_book, "serialised", None) is None and hasattr(runner_book, "serialise"):
        try:
            runner_book.serialise()
        except Exception:  # noqa: BLE001 - defensive against partial cache state
            return None

    serialised = getattr(runner_book, "serialised", None) or {}
    ex = serialised.get("ex") or {}
    available = ex.get("availableToLay") or []
    candidates: list[tuple[float, float]] = []
    for level in available:
        # serialised ladder entries are [price, size] (or dict in some forms)
        price = None
        size = None
        if isinstance(level, (list, tuple)) and len(level) >= 2:
            price, size = level[0], level[1]
        elif isinstance(level, dict):
            price = level.get("price")
            size = level.get("size")
        if price is None or size is None:
            continue
        try:
            price_f = float(price)
            size_f = float(size)
        except (TypeError, ValueError):
            continue
        if price_f <= 1.0 or size_f <= 0:
            continue
        candidates.append((price_f, size_f))

    if not candidates:
        return None
    # Best lay for consumer comparison is the lowest lay odds.
    return min(candidates, key=lambda item: item[0])


def is_market_book_usable(market_book: Any) -> bool:
    """Return True when a market book is usable for lay extraction."""
    status = str(getattr(market_book, "status", "") or getattr(market_book, "_definition_status", "") or "").upper()
    if status in {"CLOSED", "INACTIVE", "SUSPENDED"}:
        return False
    inplay = getattr(market_book, "inplay", None)
    # In-play is still usable; we do not require pre-off only.
    _ = inplay
    return True


def runner_is_usable(serialised_runner: dict[str, Any]) -> bool:
    status = str(serialised_runner.get("status") or "").upper()
    if status in {"REMOVED", "REMOVED_VACANT", "WINNER", "LOSER"}:
        return False
    # ACTIVE runners are usable; missing status is treated as usable only if lay exists.
    if status and status not in {"ACTIVE"}:
        return False
    return True


def extract_lay_prices_from_market_book(
    market_book: Any,
    *,
    catalogue_index: dict[str, dict[int, MarketSelection]],
) -> list[RunnerLayPrice]:
    """Extract best lay prices from a serialised/stream market book.

    ``catalogue_index`` maps market_id -> selection_id -> MarketSelection metadata
    captured from listMarketCatalogue. This keeps event/runner naming deterministic.
    """
    market_id = str(getattr(market_book, "market_id", "") or getattr(market_book, "marketId", "") or "")
    if not market_id:
        return []

    if not is_market_book_usable(market_book):
        return []

    meta_by_selection = catalogue_index.get(market_id, {})
    if not meta_by_selection:
        # Unknown market (not in our bounded catalogue) -> ignore.
        return []

    # MarketBookCache has .runners list of RunnerBookCache; resource has runners too.
    runners = getattr(market_book, "runners", None) or []
    results: list[RunnerLayPrice] = []
    for runner in runners:
        if getattr(runner, "serialised", None) is None and hasattr(runner, "serialise"):
            try:
                runner.serialise()
            except Exception:  # noqa: BLE001
                continue
        serialised = getattr(runner, "serialised", None) or {}
        if not runner_is_usable(serialised):
            continue
        selection_id = serialised.get("selectionId", getattr(runner, "selection_id", None))
        try:
            selection_id_int = int(selection_id)
        except (TypeError, ValueError):
            continue
        meta = meta_by_selection.get(selection_id_int)
        if meta is None:
            continue
        best = best_lay_from_runner_book(runner)
        if best is None:
            continue
        lay_odds, available_size = best
        results.append(
            RunnerLayPrice(
                market_id=market_id,
                event_id=meta.event_id,
                event_name=meta.event_name,
                event_start=meta.event_start,
                market_name=meta.market_name,
                runner_name=meta.runner_name,
                selection_id=selection_id_int,
                lay_odds=lay_odds,
                available_size=available_size,
            )
        )

    return results


def index_catalogue(catalogues: Iterable[Any]) -> dict[str, dict[int, MarketSelection]]:
    """Index catalogue selections by market_id then selection_id."""
    index: dict[str, dict[int, MarketSelection]] = {}
    for selection in flatten_catalogue_runners(catalogues):
        index.setdefault(selection.market_id, {})[selection.runner_selection_id] = selection
    return index


def collect_stream_market_books(
    stream: Any,
    *,
    market_ids: list[str],
    max_wait_seconds: float = 15.0,
    idle_seconds: float = 3.0,
) -> list[Any]:
    """Run a stream until market books are observed or timeout.

    This is used by one-shot mode. It consumes the betfairlightweight stream
    output queue/cache via ``stream.snap()`` after starting.
    """
    import queue
    import time

    if not market_ids:
        return []

    seen: set[str] = set()
    last_update = time.monotonic()
    start = last_update

    # The betfairlightweight stream puts updates on listener.output_queue when set,
    # but also updates caches. We run in a loop with small timeout.
    stream.start()
    try:
        while True:
            now = time.monotonic()
            if now - start > max_wait_seconds:
                logger.info("Stream collection reached max_wait_seconds=%s", max_wait_seconds)
                break
            if seen and (now - last_update) >= idle_seconds:
                logger.info("Stream collection idle for %ss after receiving updates", idle_seconds)
                break
            try:
                # run() is blocking; betfairlightweight stream is usually run in thread.
                # For one-shot collection we instead poll snap() after brief sleeps.
                time.sleep(0.5)
            except Exception:  # noqa: BLE001
                break

            # Collect from caches
            try:
                caches = list(getattr(getattr(stream, "_listener", None), "stream", None)._caches.values())  # type: ignore[attr-defined]
            except Exception:  # noqa: BLE001
                caches = []
            # fallback: listener.stream may not exist; try stream.listener
            if not caches:
                listener = getattr(stream, "listener", None) or getattr(stream, "_listener", None)
                stream_obj = getattr(listener, "stream", None)
                cache_map = getattr(stream_obj, "_caches", None) if stream_obj is not None else None
                if isinstance(cache_map, dict):
                    caches = list(cache_map.values())

            for cache in caches:
                market_id = str(getattr(cache, "market_id", ""))
                if market_id:
                    # consider updated when we have any runner serialised/latp/traded etc
                    if getattr(cache, "publish_time", None) is not None or getattr(cache, "_updates_processed", 0) > 0:
                        if market_id not in seen:
                            seen.add(market_id)
                            last_update = time.monotonic()

            if len(seen) >= len(market_ids):
                logger.info("Received stream updates for all %s subscribed markets", len(seen))
                # give a tiny grace period for more runner updates
                time.sleep(min(1.0, idle_seconds))
                break
    finally:
        try:
            stream.stop()
        except Exception:  # noqa: BLE001
            logger.debug("Stream stop failed (ignored)")

    # Final snapshot
    books: list[Any] = []
    listener = getattr(stream, "listener", None) or getattr(stream, "_listener", None)
    stream_obj = getattr(listener, "stream", None)
    cache_map = getattr(stream_obj, "_catches", None)
    # _caches (betfairlightweight uses _caches)
    cache_map = getattr(stream_obj, "_caches", None) if stream_obj is not None else None
    if isinstance(cache_map, dict):
        books = list(cache_map.values())
    if not books:
        try:
            snap = stream.snap()
            if isinstance(snap, list):
                books = snap
        except Exception:  # noqa: BLE001
            pass
    logger.info("Collected %s market book cache(s) from stream", len(books))
    return books
