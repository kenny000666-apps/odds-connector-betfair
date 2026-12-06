# odds-connector-betfair

Standalone Betfair Exchange **delayed** lay-price connector for football. It is a separate service/repo (not part of Matchbook, portal, or scraper repos). It consumes Betfair football Match Odds markets, extracts lay prices, matches them onto existing portal `events`/`selections`, and upserts rows into `exchange_lay_odds`.

This pass is **source + tests only**. No Docker/CI/Kubernetes/deployment changes are included.

## What it does

1. **Authenticates** to Betfair using runtime-only config and Betfair non-interactive certificate login (via `betfairlightweight`).
2. **Discovers markets** via Betting API `listMarketCatalogue` with bounded filters:
   - football only (`eventTypeIds=["1"]`)
   - `MATCH_ODDS` only (`marketTypeCodes=["MATCH_ODDS"]`)
   - open/upcoming window only (`marketStartTime` from now to now+horizon)
   - sorted by first start, capped to `BETFAIR_MAX_MARKETS` (default 200)
3. **Subscribes to prices** via Exchange Stream API for discovered market IDs only (no whole-exchange scan), requesting `EX_BEST_OFFERS` + `EX_MARKET_DEF` at 3 ladder levels.
4. **Extracts lay prices** from each runner's available-to-lay best offers:
   - picks lowest usable lay price (best lay) with positive size
   - ignores removed/inactive runners, closed/suspended markets, prices <= 1.0, zero-size quotes, and unusable updates
5. **Matches to portal** (read-only) and **upserts** into `exchange_lay_odds` (write). No events/selections are created or updated.

## Delayed data / key limits (important)

- This connector is built for Betfair's **free Delayed App Key** for development/testing.
- Delayed data is **delayed 1–180 seconds** (not live). The connector logs/calls data delayed and **must not be used as evidence of live arb latency**.
- Delayed App Key limits used by this connector: **3 price levels**, max **200 markets**, max **2 stream connections**, and delayed/conflated stream updates.
- Betfair Live App Key has a **£499 activation fee** and **read-only access is not permitted**. Do not build around it as a display-only workaround.
- Betfair app keys are for **personal betting purposes**; **commercial use requires Betfair approval**.

## Portal mapping

- Resolves exchange by registry code: `exchanges.code = 'betfair'` (active row) to get `exchange_id`. The numeric ID is never hardcoded.
- Reads portal `events` (`status='upcoming'`) and `selections` for candidate matching.
- **Event match (conservative):** normalised event name equality OR same parsed home/away team pair, and kickoff within **±15 minutes**. Ambiguous or missing matches are rejected and logged (no writes).
- **Runner match (football 1X2):** maps Betfair runners to portal selections where `selections.market='1x2'` by role:
  - home team runner -> `Home`
  - away team runner -> `Away`
  - draw runner (`Draw`/`The Draw`) -> `Draw`
- Unmatched/ambiguous runners are rejected and not written.
- **Write:** upserts matched rows into `exchange_lay_odds` only, transactional per fixture:

```sql
INSERT INTO exchange_lay_odds
    (selection_id, exchange_id, lay_odds, available_size, source, updated_at)
VALUES (%s, %s, %s, %s, %s, NOW())
ON CONFLICT (selection_id, exchange_id) DO UPDATE SET
    lay_odds = EXCLUDED.lay_odds,
    available_size = EXCLUDED.available_size,
    source = EXCLUDED.source,
    updated_at = NOW();
```

- `source` is always `'betfair'`.

## Runtime configuration (env)

No credentials are stored in code/tests/commits. Never log secrets or `DATABASE_URL`.

Required for Betfair login:

| Variable | Required | Description |
|---|---:|---|
| `BETFAIR_USERNAME` | yes | Betfair account username |
| `BETFAIR_PASSWORD` | yes | Betfair account password |
| `BETFAIR_APP_KEY` | yes | Betfair Delayed App Key (personal/dev use) |
| `BETFAIR_CERTS_DIR` | one of cert options | Directory containing Betfair client cert/key files for non-interactive login |
| `BETFAIR_CERT_FILE` + `BETFAIR_KEY_FILE` | one of cert options | Explicit cert and key file paths |
| `BETFAIR_PEM_FILE` | one of cert options | Single combined PEM file path |

Runtime options:

| Variable | Default | Description |
|---|---:|---|
| `DATABASE_URL` | unset | Postgres connection string. Required for real writes; unset + dry-run is allowed for no-DB dry-run. |
| `BETFAIR_DRY_RUN` | `0` | `1` = fetch/match/log samples, **no DB writes** |
| `BETFAIR_MODE` | `once` | `once` (bounded one-shot, CronJob-friendly) or `stream` (long-running) |
| `BETFAIR_HORIZON_HOURS` | `48` | Future market discovery window |
| `BETFAIR_MAX_MARKETS` | `200` | Max markets to subscribe to (clamped to delayed-key limit 200) |
| `BETFAIR_STREAM_CONFLATE_MS` | `1000` | Stream conflation rate (ms) |
| `BETFAIR_STREAM_HEARTBEAT_MS` | `5000` | Stream heartbeat (ms) |
| `BETFAIR_STREAM_MAX_WAIT_SECONDS` | `20` | One-shot mode max wait for stream updates |
| `BETFAIR_STREAM_IDLE_SECONDS` | `3` | One-shot mode idle grace after updates |
| `BETFAIR_RECONNECT_SECONDS` | `5` | Initial reconnect backoff for stream mode |
| `BETFAIR_LOG_LEVEL` | `INFO` | Logging level |
| `BETFAIR_LOCALE` | unset | Optional Betfair locale |

## Dry run

Dry-run performs discovery + stream collection (or real extraction path) + matching logic and logs counts/sample lay prices, but performs **no DB writes**.

```bash
BETFAIR_DRY_RUN=1 \
BETFAIR_USERNAME=... \
BETFAIR_PASSWORD=... \
BETFAIR_APP_KEY=... \
BETFAIR_CERTS_DIR=/path/to/certs \
python main.py
```

If `DATABASE_URL` is set in dry-run, it may be used for read-only matching to portal events/selections; still no writes. If `DATABASE_URL` is not set, dry-run logs extracted delayed lay samples without DB matching.

## One-shot / stream modes

```bash
# One-shot (CronJob-friendly)
BETFAIR_MODE=once python main.py

# Long-running delayed stream with reconnect/resubscribe
BETFAIR_MODE=stream python main.py
```

## Development / tests

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
pip install pytest
pytest -q
```

Tests are offline only: they do not contact Betfair or Postgres and contain no credentials.

## Scope / non-goals

- No Matchbook/portal/scraper changes.
- No Docker/CI/K8s/deployment manifests in this pass.
- No event/selection creation.
- No live-latency claims.
