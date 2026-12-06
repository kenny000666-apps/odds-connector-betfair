"""CLI entry point: Betfair delayed lay prices -> match portal -> store.

Modes
-----
* One-shot (default): discover markets, collect a bounded stream snapshot, match,
  then store once and exit. Suitable for a CronJob.
* Stream mode: keep the Exchange Stream running and upsert on each market update.

Safety
------
* Uses Betfair Delayed App Key settings by default and calls data delayed in
  logs/docs. Never claims live latency.
* Never logs passwords, app keys, certificate contents, or DATABASE_URL.
* Dry-run fetches/matches and logs samples but performs no DB writes.
"""

from __future__ import annotations

import argparse
import logging
import os
import signal
import sys
import threading
import time
from typing import Any

from typing import Any

try:
    import psycopg
except Exception:  # pragma: no cover - allows unit tests without DB driver installed
    psycopg = Any  # type: ignore[assignment]

import betfairlightweight

from betfair_client import (
    BetfairConfigError,
    DEFAULT_HORIZON_HOURS,
    DEFAULT_MAX_MARKETS,
    DEFAULT_STREAM_CONFLATE_MS,
    DEFAULT_STREAM_HEARTBEAT_MS,
    DELAYED_MAX_MARKETS,
    build_client,
    build_market_book_filter,
    build_market_data_filter,
    extract_lay_prices_from_market_book,
    index_catalogue,
    list_match_odds_markets,
    load_config_from_env,
    login_client,
    logout_client,
)
from matcher import match_all
from store import store_all

logger = logging.getLogger("odds_connector_betfair")

DEFAULT_LOG_LEVEL = "INFO"
DEFAULT_MAX_WAIT_SECONDS = 20.0
DEFAULT_IDLE_SECONDS = 3.0


def setup_logging(level: str) -> None:
    logging.basicConfig(
        level=getattr(logging, (level or DEFAULT_LOG_LEVEL).upper(), logging.INFO),
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )


def get_runtime_options() -> dict[str, Any]:
    return {
        "dry_run": os.getenv("BETFAIR_DRY_RUN", "0") == "1",
        "log_level": os.getenv("BETFAIR_LOG_LEVEL", DEFAULT_LOG_LEVEL),
        "mode": os.getenv("BETFAIR_MODE", "once").strip().lower(),
        "max_wait_seconds": float(os.getenv("BETFAIR_STREAM_MAX_WAIT_SECONDS", str(DEFAULT_MAX_WAIT_SECONDS))),
        "idle_seconds": float(os.getenv("BETFAIR_STREAM_IDLE_SECONDS", str(DEFAULT_IDLE_SECONDS))),
        "reconnect_seconds": float(os.getenv("BETFAIR_RECONNECT_SECONDS", "5")),
        "database_url": os.getenv("DATABASE_URL"),
    }


def _print_dry_run_summary(runners: list[Any], results: list[Any]) -> None:
    logger.info("=== DRY RUN SUMMARY (delayed data, no DB writes) ===")
    logger.info("Runner lay prices extracted: %s", len(runners))
    matched = sum(len(r.matched_runners) for r in results)
    unmatched = sum(len(r.unmatched_runners) for r in results)
    rejected = [r for r in results if r.rejection_reason]
    logger.info(
        "Events considered: %s matched_runners=%s unmatched_runners=%s rejected_events=%s",
        len(results),
        matched,
        unmatched,
        len(rejected),
    )
    for r in results:
        if r.rejection_reason:
            logger.warning(
                "Rejected/unmatched event '%s' start=%s reason=%s unmatched=%s",
                r.event_name,
                r.event_start,
                r.rejection_reason,
                r.unmatched_runners,
            )
    shown = 0
    for r in results:
        for m in r.matched_runners:
            logger.info(
                "SAMPLE lay: event=%s selection=%s lay=%.3f avail=%.2f",
                r.event_name,
                m.selection_name,
                m.lay_odds,
                m.available_size,
            )
            shown += 1
            if shown >= 10:
                break
        if shown >= 10:
            break
    logger.info("=== END DRY RUN ===")


def _store_results(results: list[Any], *, database_url: str | None, dry_run: bool) -> int:
    if dry_run:
        all_runners = [m for r in results for m in r.matched_runners]
        _print_dry_run_summary(all_runners, results)
        return 0

    if not database_url:
        logger.error("DATABASE_URL is not set and BETFAIR_DRY_RUN is not 1; refusing to write")
        return 1

    conn = psycopg.connect(database_url)
    try:
        writable = [r for r in results if r.portal_event is not None and not r.rejection_reason and r.matched_runners]
        rejected = [r for r in results if r.rejection_reason or r.unmatched_runners]
        result = store_all(conn, writable)
        logger.info(
            "Stored %s lay row(s) across %s fixture(s) (skipped %s empty, rejected %s)",
            result.written,
            result.fixtures,
            result.skipped_fixtures,
            len(rejected),
        )
        return 0
    finally:
        conn.close()


def run_once(config, options: dict[str, Any]) -> int:
    client = build_client(config)
    login_client(client)
    try:
        catalogues = list_match_odds_markets(
            client,
            horizon_hours=config.horizon_hours,
            max_markets=config.max_markets,
        )
        market_ids = [str(getattr(c, "market_id", "")) for c in catalogues if getattr(c, "market_id", None)]
        market_ids = market_ids[: config.max_markets]
        if not market_ids:
            logger.info("No football MATCH_ODDS markets discovered in horizon; nothing to do")
            return 0

        if len(market_ids) > DELAYED_MAX_MARKETS:
            logger.warning("Market count %s exceeds delayed limit; truncating", len(market_ids))
            market_ids = market_ids[:DELAYED_MAX_MARKETS]

        catalogue_index = index_catalogue(catalogues)
        logger.info(
            "Subscribing to %s market(s) via Exchange Stream (delayed data, conflate_ms=%s)",
            len(market_ids),
            config.stream_conflate_ms,
        )

        listener = betfairlightweight.StreamListener(max_latency=0.5)
        stream = client.streaming.create_stream(listener=listener)

        # Run stream in background thread; we snapshot caches.
        stop_event = threading.Event()

        def _run_stream() -> None:
            try:
                stream.subscribe_to_markets(
                    market_filter=build_market_book_filter(market_ids),
                    market_data_filter=build_market_data_filter(ladder_levels=3),
                    conflate_ms=config.stream_conflate_ms,
                    heartbeat_ms=config.stream_heartbeat_ms,
                    initial_clk=getattr(listener, "initial_clk", None),
                    clk=getattr(listener, "clk", None),
                )
                stream.start()
            except Exception as exc:  # noqa: BLE001
                if not stop_event.is_set():
                    logger.error("Stream ended with error: %s", exc)

        t = threading.Thread(target=_run_stream, name="betfair-stream", daemon=True)
        t.start()

        # Wait for cache updates.
        start = time.monotonic()
        last_seen = 0
        last_change = start
        while True:
            time.sleep(0.5)
            books = _snapshot_books(listener)
            seen = sum(1 for b in books if getattr(b, "_updates_processed", 0) > 0)
            now = time.monotonic()
            if seen != last_seen:
                last_seen = seen
                last_change = now
            if seen >= len(market_ids):
                time.sleep(min(1.0, options["idle_seconds"]))
                break
            if now - start >= options["max_wait_seconds"]:
                logger.info("Reached stream max wait (%ss); proceeding with %s updated market(s)", options["max_wait_seconds"], seen)
                break
            if seen > 0 and (now - last_change) >= options["idle_seconds"]:
                logger.info("Stream idle for %ss; proceeding with %s updated market(s)", options["idle_seconds"], seen)
                break

        stop_event.set()
        try:
            stream.stop()
        except Exception:  # noqa: BLE001
            pass
        t.join(timeout=5)

        books = _snapshot_books(listener)
        logger.info("Collected %s market book cache(s) from delayed stream", len(books))

        runners = []
        for book in books:
            runners.extend(extract_lay_prices_from_market_book(book, catalogue_index=catalogue_index))

        logger.info("Extracted %s usable runner lay price(s) from delayed Betfair stream", len(runners))

        if options["dry_run"] or config.dry_run:
            # Match without DB by using an empty candidate set only when DB unavailable?
            # Dry-run still needs DB for matching unless caller provides none; but we must not write.
            # If DATABASE_URL is present, we can read for matching; if absent, we log extracted prices only.
            database_url = options.get("database_url")
            if not database_url:
                _print_dry_run_summary_no_db(runners)
                return 0
            conn = psycopg.connect(database_url)
            try:
                results = match_all(runners, conn)
            finally:
                conn.close()
            _print_dry_run_summary(runners, results)
            return 0

        database_url = options.get("database_url")
        if not database_url:
            logger.error("DATABASE_URL is not set and BETFAIR_DRY_RUN is not 1; refusing to write")
            return 1
        conn = psycopg.connect(database_url)
        try:
            results = match_all(runners, conn)
        finally:
            conn.close()
        return _store_results(results, database_url=database_url, dry_run=False)
    finally:
        logout_client(client)


def _snapshot_books(listener: Any) -> list[Any]:
    stream_obj = getattr(listener, "stream", None)
    cache_map = getattr(stream_obj, "_caches", None) if stream_obj is not None else None
    if isinstance(cache_map, dict):
        return list(cache_map.values())
    return []


def _print_dry_run_summary_no_db(runners: list[Any]) -> None:
    logger.info("=== DRY RUN SUMMARY (delayed data, no DB connection) ===")
    logger.info("Runner lay prices extracted: %s", len(runners))
    for r in runners[:10]:
        logger.info(
            "SAMPLE lay: market=%s event=%s runner=%s lay=%.3f avail=%.2f start=%s",
            r.market_id,
            r.event_name,
            r.runner_name,
            r.lay_odds,
            r.available_size,
            r.event_start,
        )
    logger.info("=== END DRY RUN (no DB writes, no DB match) ===")


def run_stream(config, options: dict[str, Any]) -> int:
    """Long-running stream mode with reconnect/resubscribe.

    Preserves Betfair stream clock (initial_clk/clk) across reconnects so
    betfairlightweight can resume cache state as supported by the stream API.
    """
    stop = {"value": False}

    def _handle_signal(_signum, _frame):
        stop["value"] = True
        logger.info("Stop signal received; exiting stream loop")

    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT, _handle_signal)

    backoff = max(1.0, options["reconnect_seconds"])
    clk_state: dict[str, str | None] = {"initial_clk": None, "clk": None}
    while not stop["value"]:
        try:
            rc = _run_stream_session(config, options, stop, clk_state)
            if stop["value"]:
                return 0
            logger.warning("Stream session ended (rc=%s); reconnecting in %.1fs", rc, backoff)
        except Exception as exc:  # noqa: BLE001
            logger.error("Stream session failed: %s; reconnecting in %.1fs", exc, backoff)
        time.sleep(backoff)
        backoff = min(backoff * 2, 60.0)
    return 0


def _run_stream_session(config, options: dict[str, Any], stop: dict[str, bool], clk_state: dict[str, str | None]) -> int:
    client = build_client(config)
    login_client(client)
    try:
        catalogues = list_match_odds_markets(
            client,
            horizon_hours=config.horizon_hours,
            max_markets=config.max_markets,
        )
        market_ids = [str(getattr(c, "market_id", "")) for c in catalogues if getattr(c, "market_id", None)]
        market_ids = market_ids[: config.max_markets]
        if not market_ids:
            logger.info("No football MATCH_ODDS markets discovered; sleeping before rediscovery")
            time.sleep(30)
            return 0

        catalogue_index = index_catalogue(catalogues)
        logger.info("Starting long-running delayed stream for %s market(s)", len(market_ids))

        output_queue: Any = __import__("queue").Queue()
        listener = betfairlightweight.StreamListener(output_queue=output_queue, max_latency=0.5)
        # Restore clock tokens from previous session when available.
        if clk_state.get("initial_clk"):
            listener.initial_clk = clk_state["initial_clk"]
        if clk_state.get("clk"):
            listener.clock = clk_state["clk"]
        stream = client.streaming.create_stream(listener=listener)

        stream.subscribe_to_markets(
            market_filter=build_market_book_filter(market_ids),
            market_data_filter=build_market_data_filter(ladder_levels=3),
            conflate_ms=config.stream_conflate_ms,
            heartbeat_ms=config.stream_heartbeat_ms,
            initial_clk=clk_state.get("initial_clk"),
            clk=clk_state.get("clk"),
        )

        # Run stream in a thread so we can consume queue and stop.
        def _run() -> None:
            try:
                stream.start()
            except Exception as exc:  # noqa: BLE001
                if not stop["value"]:
                    logger.error("Betfair stream stopped unexpectedly: %s", exc)

        t = threading.Thread(target=_run, name="betfair-stream-run", daemon=True)
        t.start()

        last_store = 0.0
        while not stop["value"] and t.is_alive():
            try:
                item = output_queue.get(timeout=1.0)
            except Exception:
                item = None
            # capture latest clocks for reconnect
            clk_state["initial_clk"] = getattr(listener, "initial_clk", clk_state.get("initial_clk"))
            clk_state["clk"] = getattr(listener, "clock", clk_state.get("clk"))
            if item is None:
                continue
            # item may be a list of market books
            books = item if isinstance(item, list) else [item]
            runners = []
            for book in books:
                runners.extend(extract_lay_prices_from_market_book(book, catalogue_index=catalogue_index))
            if not runners:
                continue
            # throttle DB writes a bit
            now = time.monotonic()
            if now - last_store < 1.0:
                continue
            last_store = now

            database_url = options.get("database_url")
            dry_run = options["dry_run"] or config.dry_run
            if dry_run:
                if database_url:
                    conn = psycopg.connect(database_url)
                    try:
                        results = match_all(runners, conn)
                    finally:
                        conn.close()
                    _print_dry_run_summary(runners, results)
                else:
                    _print_dry_run_summary_no_db(runners)
                continue

            if not database_url:
                logger.error("DATABASE_URL is not set and BETFAIR_DRY_RUN is not 1; refusing to write")
                return 1
            conn = psycopg.connect(database_url)
            try:
                results = match_all(runners, conn)
                _store_results(results, database_url=database_url, dry_run=False)
            finally:
                conn.close()

        try:
            stream.stop()
        except Exception:  # noqa: BLE001
            pass
        t.join(timeout=5)
        clk_state["initial_clk"] = getattr(listener, "initial_clk", clk_state.get("initial_clk"))
        clk_state["clk"] = getattr(listener, "clock", clk_state.get("clk"))
        return 0
    finally:
        logout_client(client)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Betfair delayed lay-price connector (football MATCH_ODDS)")
    parser.add_argument("--dry-run", action="store_true", help="Fetch/match and log samples; no DB writes")
    parser.add_argument("--mode", choices=["once", "stream"], help="Run once (CronJob) or keep a delayed stream running")
    args = parser.parse_args(argv)

    options = get_runtime_options()
    if args.dry_run:
        options["dry_run"] = True
    if args.mode:
        options["mode"] = args.mode

    setup_logging(options["log_level"])

    logger.info(
        "Starting odds-connector-betfair (mode=%s dry_run=%s horizon_hours=%s max_markets<=%s delayed_data=true)",
        options["mode"],
        options["dry_run"],
        os.getenv("BETFAIR_HORIZON_HOURS", str(DEFAULT_HORIZON_HOURS)),
        os.getenv("BETFAIR_MAX_MARKETS", str(DEFAULT_MAX_MARKETS)),
    )
    logger.info(
        "Betfair data is delayed (Delayed App Key). This connector must not be used as evidence of live arb latency."
    )

    try:
        config = load_config_from_env()
    except BetfairConfigError as exc:
        # Do not include secrets; message is safe.
        logger.error("Configuration error: %s", exc)
        return 1

    try:
        if options["mode"] == "stream":
            return run_stream(config, options)
        return run_once(config, options)
    except BetfairConfigError as exc:
        logger.error("Configuration error: %s", exc)
        return 1
    except KeyboardInterrupt:
        logger.info("Interrupted")
        return 0
    except Exception as exc:  # noqa: BLE001
        logger.exception("Unhandled error in connector run: %s", exc)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
