"""Offline tests for Betfair client helpers (no network, no DB)."""

from datetime import datetime, timezone

from betfair_client import (
    RunnerLayPrice,
    best_lay_from_runner_book,
    build_market_book_filter,
    build_market_catalogue_filter,
    build_market_data_filter,
    extract_lay_prices_from_market_book,
    flatten_catalogue_runners,
    index_catalogue,
)


class Obj:
    def __init__(self, **kwargs):
        self.__dict__.update(kwargs)


class FakeRunnerBook:
    def __init__(self, selection_id, status="ACTIVE", available_to_lay=None):
        self.selection_id = selection_id
        self.serialised = None
        self._status = status
        self._available_to_lay = available_to_lay or []

    def serialise(self):
        self.serialised = {
            "selectionId": self.selection_id,
            "status": self._status,
            "ex": {
                "availableToLay": self._available_to_lay,
                "availableToBack": [],
                "tradedVolume": [],
            },
        }


class FakeMarketBook:
    def __init__(self, market_id, runners, status="OPEN"):
        self.market_id = market_id
        self.runners = runners
        self.status = status
        self._updates_processed = 1
        self.publish_time = 123


def test_build_market_catalogue_filter_is_bounded_and_football_match_odds():
    now = datetime(2026, 12, 6, 12, 0, tzinfo=timezone.utc)
    f = build_market_catalogue_filter(now=now, horizon_hours=6)

    assert f["eventTypeIds"] == ["1"]
    assert f["marketTypeCodes"] == ["MATCH_ODDS"]
    # betfairlightweight serialises datetimes to ISO strings
    assert str(f["marketStartTime"]["from"]).startswith("2026-12-06T12:00:00")
    assert str(f["marketStartTime"]["to"]).startswith("2026-12-06T18:00:00")


def test_build_market_data_filter_requests_best_offers_and_def_and_depth_3():
    f = build_market_data_filter(ladder_levels=99)
    assert f["fields"] == ["EX_BEST_OFFERS", "EX_MARKET_DEF"]
    assert f["ladderLevels"] == 3  # clamped to delayed-key limit


def test_build_market_book_filter_contains_market_ids():
    f = build_market_book_filter(["1.1", "1.2"])
    assert f["marketIds"] == ["1.1", "1.2"]


def test_best_lay_from_runner_book_picks_lowest_positive_lay():
    runner = FakeRunnerBook(10, available_to_lay=[[3.6, 10.0], [3.5, 25.0], [3.4, 0.0]])
    assert best_lay_from_runner_book(runner) == (3.5, 25.0)


def test_best_lay_ignores_invalid_prices_and_sizes():
    runner = FakeRunnerBook(
        10,
        available_to_lay=[[1.0, 10.0], [0, 10.0], [2.2, 0.0], ["bad", 10], [2.3, "bad"], [2.2, 5.5]],
    )
    assert best_lay_from_runner_book(runner) == (2.2, 5.5)


def test_best_lay_returns_none_when_no_usable_lay():
    runner = FakeRunnerBook(10, available_to_lay=[])
    assert best_lay_from_runner_book(runner) is None


def test_flatten_catalogue_runners_extracts_metadata():
    catalogues = [
        Obj(
            market_id="1.234",
            market_name="Match Odds",
            event=Obj(id="99", name="Fulham v Brentford", open_date=datetime(2026, 12, 6, 15, 0, tzinfo=timezone.utc)),
            runners=[
                Obj(selection_id=111, runner_name="Fulham", handicap=0.0),
                Obj(selection_id=222, runner_name="Brentford", handicap=0.0),
                Obj(selection_id=333, runner_name="The Draw", handicap=0.0),
            ],
        )
    ]

    rows = flatten_catalogue_runners(catalogues)
    assert len(rows) == 3
    assert rows[0].market_id == "1.234"
    assert rows[0].event_name == "Fulham v Brentford"
    assert rows[0].event_start.startswith("2026-12-06T15:00:00")
    assert rows[2].runner_name == "The Draw"


def test_extract_lay_prices_from_market_book_maps_selection_metadata_and_filters():
    catalogues = [
        Obj(
            market_id="1.234",
            market_name="Match Odds",
            event=Obj(id="99", name="Fulham v Brentford", open_date="2026-12-06T15:00:00Z"),
            runners=[
                Obj(selection_id=111, runner_name="Fulham", handicap=0.0),
                Obj(selection_id=222, runner_name="Brentford", handicap=0.0),
                Obj(selection_id=333, runner_name="The Draw", handicap=0.0),
            ],
        )
    ]
    idx = index_catalogue(catalogues)

    market_book = FakeMarketBook(
        market_id="1.234",
        status="OPEN",
        runners=[
            FakeRunnerBook(111, status="ACTIVE", available_to_lay=[[2.1, 120.0], [2.2, 50.0]]),
            FakeRunnerBook(222, status="ACTIVE", available_to_lay=[[3.4, 80.0]]),
            FakeRunnerBook(333, status="ACTIVE", available_to_lay=[]),  # no lay
            FakeRunnerBook(444, status="ACTIVE", available_to_lay=[[9.0, 1.0]]),  # unknown selection
            FakeRunnerBook(111, status="REMOVED", available_to_lay=[[1.5, 99.0]]),  # removed
        ],
    )

    prices = extract_lay_prices_from_market_book(market_book, catalogue_index=idx)
    assert len(prices) == 2
    by_sel = {p.selection_id: p for p in prices}
    assert by_sel[111].runner_name == "Fulham"
    assert by_sel[111].lay_odds == 2.1
    assert by_sel[111].available_size == 120.0
    assert by_sel[111].event_name == "Fulham v Brentford"
    assert by_sel[222].runner_name == "Brentford"


def test_extract_lay_prices_ignores_suspended_closed_market():
    catalogues = [
        Obj(
            market_id="1.234",
            market_name="Match Odds",
            event=Obj(id="99", name="Fulham v Brentford", open_date="2026-12-06T15:00:00Z"),
            runners=[Obj(selection_id=111, runner_name="Fulham", handicap=0.0)],
        )
    ]
    idx = index_catalogue(catalogues)
    market_book = FakeMarketBook(
        market_id="1.234",
        status="SUSPENDED",
        runners=[FakeRunnerBook(111, status="ACTIVE", available_to_lay=[[2.1, 120.0]])],
    )
    assert extract_lay_prices_from_market_book(market_book, catalogue_index=idx) == []


def test_extract_lay_prices_ignores_unknown_market():
    market_book = FakeMarketBook(
        market_id="9.999",
        status="OPEN",
        runners=[FakeRunnerBook(111, status="ACTIVE", available_to_lay=[[2.1, 120.0]])],
    )
    assert extract_lay_prices_from_market_book(market_book, catalogue_index={}) == []

def test_stream_cache_update_parsing_extracts_lay_prices_without_network():
    # Uses betfairlightweight's own cache objects to simulate a stream update (no network/auth).
    from betfairlightweight.streaming.cache import MarketBookCache

    cache = MarketBookCache(
        "1.234",
        publish_time=1000,
        lightweight=True,
        calculate_market_tv=False,
        cumulative_runner_tv=False,
    )
    market_definition = {
        "bspMarket": False,
        "turnInPlayEnabled": True,
        "persistenceEnabled": True,
        "marketBaseRate": 5,
        "eventId": "32931",
        "eventTypeId": "1",
        "numberOfWinners": 1,
        "bettingType": "ODDS",
        "marketType": "MATCH_ODDS",
        "marketTime": "2026-12-06T15:00:00.000Z",
        "suspendTime": "2026-12-06T15:00:00.000Z",
        "bspReconciled": False,
        "complete": True,
        "inPlay": False,
        "crossMatching": True,
        "runnersVoidable": False,
        "numberOfActiveRunners": 3,
        "betDelay": 0,
        "status": "OPEN",
        "runners": [
            {"status": "ACTIVE", "sortPriority": 1, "id": 111, "name": "Fulham"},
            {"status": "ACTIVE", "sortPriority": 2, "id": 222, "name": "Brentford"},
            {"status": "ACTIVE", "sortPriority": 3, "id": 333, "name": "The Draw"},
        ],
        "regulators": ["MR_INT"],
        "countryCode": "GB",
    }
    cache.update_cache(
        {
            "marketDefinition": market_definition,
            "rc": [
                {"atb": [[2.1, 120]], "atl": [[2.2, 50]], "id": 111},
                {"atl": [[3.5, 80]], "id": 222},
                {"atl": [[3.8, 0]], "id": 333},  # zero size ignored
            ],
            "id": "1.234",
        },
        publish_time=1000,
        active=True,
    )

    catalogues = [
        Obj(
            market_id="1.234",
            market_name="Match Odds",
            event=Obj(id="99", name="Fulham v Brentford", open_date="2026-12-06T15:00:00Z"),
            runners=[
                Obj(selection_id=111, runner_name="Fulham", handicap=0.0),
                Obj(selection_id=222, runner_name="Brentford", handicap=0.0),
                Obj(selection_id=333, runner_name="The Draw", handicap=0.0),
            ],
        )
    ]
    idx = index_catalogue(catalogues)

    prices = extract_lay_prices_from_market_book(cache, catalogue_index=idx)
    by_sel = {p.selection_id: p for p in prices}
    assert set(by_sel.keys()) == {111, 222}
    assert by_sel[111].lay_odds == 2.2
    assert by_sel[111].available_size == 50.0
    assert by_sel[222].lay_odds == 3.5
