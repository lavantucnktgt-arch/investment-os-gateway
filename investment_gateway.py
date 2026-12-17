from fastapi import FastAPI, Query
from pydantic import BaseModel, Field
from fastapi.responses import HTMLResponse
import asyncio
import time
import json
import os
import uuid
import base64
import gzip
import urllib.request
import urllib.error
import httpx
from collections import OrderedDict
try:
    import psycopg
except Exception:
    psycopg = None
from adapters.dnse import fetch_dnse_ohlcv
app = FastAPI(
    title="Investment OS Data Gateway",
    version="8.3.0",
)
# ---------------------------------------------------------------------------
# NEON POSTGRES STORAGE (Render Free compatible; no local persistent disk)
# ---------------------------------------------------------------------------
NEON_SCHEMA_VERSION = 1
def _db_connect():
    """Open a short-lived Neon connection. DATABASE_URL must be set on Render."""
    dsn = os.getenv("DATABASE_URL", "").strip()
    if not dsn:
        raise RuntimeError("DATABASE_URL is not configured in Render")
    if psycopg is None:
        raise RuntimeError("Missing dependency psycopg[binary]; add it to requirements.txt")
    return psycopg.connect(dsn, connect_timeout=12)
def _db_init():
    """Create the small set of tables used for resumable RS storage."""
    with _db_connect() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                CREATE TABLE IF NOT EXISTS investment_rs_runs (
                    run_id TEXT PRIMARY KEY,
                    symbols JSONB NOT NULL,
                    days INTEGER NOT NULL,
                    concurrency INTEGER NOT NULL,
                    batch_size INTEGER NOT NULL,
                    status TEXT NOT NULL DEFAULT 'RUNNING',
                    ranking_status TEXT NOT NULL DEFAULT 'NOT_READY',
                    requested_symbols INTEGER NOT NULL,
                    processed_symbols INTEGER NOT NULL DEFAULT 0,
                    eligible_symbols INTEGER NOT NULL DEFAULT 0,
                    empty_symbols INTEGER NOT NULL DEFAULT 0,
                    insufficient_history_symbols INTEGER NOT NULL DEFAULT 0,
                    failed_symbols INTEGER NOT NULL DEFAULT 0,
                    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                    finished_at TIMESTAMPTZ
                )
            """)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS investment_rs_results (
                    run_id TEXT NOT NULL REFERENCES investment_rs_runs(run_id) ON DELETE CASCADE,
                    symbol TEXT NOT NULL,
                    result JSONB NOT NULL,
                    result_status TEXT NOT NULL,
                    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                    PRIMARY KEY (run_id, symbol)
                )
            """)
            cur.execute("CREATE INDEX IF NOT EXISTS investment_rs_runs_status_idx ON investment_rs_runs(status, updated_at DESC)")
        conn.commit()
    return True
def _db_create_run(symbols, days, concurrency, batch_size):
    _db_init()
    run_id = uuid.uuid4().hex
    with _db_connect() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                INSERT INTO investment_rs_runs
                (run_id, symbols, days, concurrency, batch_size, requested_symbols, status, ranking_status)
                VALUES (%s, %s::jsonb, %s, %s, %s, %s, 'RUNNING', 'NOT_READY')
            """, (run_id, json.dumps(symbols), days, concurrency, batch_size, len(symbols)))
        conn.commit()
    return run_id
def _db_save_batch(run_id, results):
    if not run_id:
        raise RuntimeError("run_id is required to persist RS batch")
    _db_init()
    with _db_connect() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT 1 FROM investment_rs_runs WHERE run_id=%s", (run_id,))
            if not cur.fetchone():
                raise RuntimeError("RS run was not found in Neon; start a new run")
            for item in results:
                symbol = str(item.get("symbol", "")).strip().upper()
                if not symbol:
                    continue
                cur.execute("""
                    INSERT INTO investment_rs_results (run_id, symbol, result, result_status)
                    VALUES (%s, %s, %s::jsonb, %s)
                    ON CONFLICT (run_id, symbol) DO UPDATE SET
                      result=EXCLUDED.result,
                      result_status=EXCLUDED.result_status,
                      updated_at=NOW()
                """, (run_id, symbol, json.dumps(item, ensure_ascii=False), str(item.get("status", "ERROR"))))
            cur.execute("""
                UPDATE investment_rs_runs r SET
                  processed_symbols=(SELECT COUNT(*) FROM investment_rs_results x WHERE x.run_id=r.run_id),
                  eligible_symbols=(SELECT COUNT(*) FROM investment_rs_results x WHERE x.run_id=r.run_id AND x.result_status='ELIGIBLE'),
                  empty_symbols=(SELECT COUNT(*) FROM investment_rs_results x WHERE x.run_id=r.run_id AND x.result_status='EMPTY'),
                  insufficient_history_symbols=(SELECT COUNT(*) FROM investment_rs_results x WHERE x.run_id=r.run_id AND x.result_status='INSUFFICIENT_HISTORY'),
                  failed_symbols=(SELECT COUNT(*) FROM investment_rs_results x WHERE x.run_id=r.run_id AND x.result_status='ERROR'),
                  status='RUNNING', ranking_status='NOT_READY', updated_at=NOW()
                WHERE r.run_id=%s
            """, (run_id,))
        conn.commit()
    return True
def _db_run_exists(run_id):
    _db_init()
    with _db_connect() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT 1 FROM investment_rs_runs WHERE run_id=%s", (run_id,))
            return cur.fetchone() is not None
def _db_get_run(run_id):
    _db_init()
    with _db_connect() as conn:
        with conn.cursor() as cur:
            cur.execute("""SELECT run_id, symbols, days, concurrency, batch_size, status, ranking_status,
                                 requested_symbols, processed_symbols, eligible_symbols, empty_symbols,
                                 insufficient_history_symbols, failed_symbols, created_at, updated_at
                          FROM investment_rs_runs WHERE run_id=%s""", (run_id,))
            row = cur.fetchone()
            if not row:
                return None
            keys = ["run_id", "symbols", "days", "concurrency", "batch_size", "status", "ranking_status",
                    "requested_symbols", "processed_symbols", "eligible_symbols", "empty_symbols",
                    "insufficient_history_symbols", "failed_symbols", "created_at", "updated_at"]
            data = dict(zip(keys, row))
            cur.execute("SELECT result FROM investment_rs_results WHERE run_id=%s", (run_id,))
            data["results"] = [r[0] for r in cur.fetchall()]
            return data
def _db_get_latest_resumable():
    _db_init()
    with _db_connect() as conn:
        with conn.cursor() as cur:
            cur.execute("""SELECT run_id FROM investment_rs_runs
                          WHERE status IN ('RUNNING','INCOMPLETE')
                            AND updated_at > NOW() - INTERVAL '7 days'
                          ORDER BY updated_at DESC LIMIT 1""")
            row = cur.fetchone()
    return _db_get_run(row[0]) if row else None
def _db_finalize_run(run_id, symbols, results, days, concurrency, batch_size):
    _db_init()
    _db_save_batch(run_id, results)
    by_symbol = {str(x.get("symbol", "")).upper(): x for x in results if isinstance(x, dict) and x.get("symbol")}
    missing = [s for s in symbols if s not in by_symbol]
    failed = [s for s in symbols if s in by_symbol and by_symbol[s].get("status") == "ERROR"]
    if missing or failed:
        raise RuntimeError(f"Cannot finalize RS: missing={len(missing)}, failed={len(failed)}")
    with _db_connect() as conn:
        with conn.cursor() as cur:
            cur.execute("""UPDATE investment_rs_runs SET status='FINAL', ranking_status='FINAL',
                          processed_symbols=%s, eligible_symbols=%s, empty_symbols=%s,
                          insufficient_history_symbols=%s, failed_symbols=0,
                          days=%s, concurrency=%s, batch_size=%s,
                          finished_at=NOW(), updated_at=NOW() WHERE run_id=%s""",
                        (len(results), sum(1 for x in results if x.get('status')=='ELIGIBLE'),
                         sum(1 for x in results if x.get('status')=='EMPTY'),
                         sum(1 for x in results if x.get('status')=='INSUFFICIENT_HISTORY'),
                         days, concurrency, batch_size, run_id))
        conn.commit()
    return True
def _db_restore_latest_final():
    _db_init()
    with _db_connect() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT run_id FROM investment_rs_runs WHERE ranking_status='FINAL' ORDER BY finished_at DESC NULLS LAST LIMIT 1")
            row = cur.fetchone()
    if not row:
        return None
    return _db_get_run(row[0])
def _db_healthcheck():
    _db_init()
    with _db_connect() as conn:
        with conn.cursor() as cur:
            cur.execute("CREATE TABLE IF NOT EXISTS investment_rs_healthcheck (probe_key TEXT PRIMARY KEY, checked_at TIMESTAMPTZ NOT NULL)")
            cur.execute("INSERT INTO investment_rs_healthcheck (probe_key, checked_at) VALUES ('render_probe', NOW()) ON CONFLICT (probe_key) DO UPDATE SET checked_at=EXCLUDED.checked_at")
            cur.execute("SELECT current_database(), NOW(), checked_at FROM investment_rs_healthcheck WHERE probe_key='render_probe'")
            row = cur.fetchone()
        conn.commit()
    return {"connected": True, "database": row[0], "server_time": row[1].isoformat(), "write_read_test": "OK"}
def _load_final_run_into_cache(run):
    """Rebuild in-memory response cache from the durable Neon results."""
    if not run or run.get("ranking_status") != "FINAL":
        return False
    symbols = run.get("symbols") or []
    by_symbol = {str(x.get("symbol", "")).upper(): x for x in run.get("results", []) if isinstance(x, dict) and x.get("symbol")}
    ordered = [by_symbol[s] for s in symbols if s in by_symbol]
    rows = _build_rs_rows(ordered)
    RS_CACHE.update({
        "status": ("OK" if run.get("status") == "FINAL" else run.get("status", "OK")), "ranking_status": "FINAL",
        "requested_symbols": run.get("requested_symbols", len(symbols)),
        "processed_symbols": run.get("processed_symbols", len(ordered)),
        "successful_symbols": sum(1 for x in ordered if x.get("status") in ("ELIGIBLE", "INSUFFICIENT_HISTORY")),
        "eligible_symbols": len(rows), "empty_symbols": sum(1 for x in ordered if x.get("status")=="EMPTY"),
        "insufficient_history_symbols": sum(1 for x in ordered if x.get("status")=="INSUFFICIENT_HISTORY"),
        "failed_symbols": sum(1 for x in ordered if x.get("status")=="ERROR"),
        "days": run.get("days", 600), "concurrency": run.get("concurrency", 6),
        "batch_size": run.get("batch_size", 50),
        "completed_batches": (len(symbols) + run.get("batch_size", 50) - 1) // run.get("batch_size", 50),
        "total_batches": (len(symbols) + run.get("batch_size", 50) - 1) // run.get("batch_size", 50),
        "symbols": symbols, "results": ordered, "rows": rows,
        "by_symbol": {x["symbol"]: x for x in rows},
        "storage_mode": "NEON_POSTGRES", "checkpoint_persisted": True,
        "checkpoint_saved_at": run.get("updated_at").isoformat() if run.get("updated_at") else None,
        "checkpoint_error": None,
        "storage_note": "RS results are stored in Neon PostgreSQL and can be restored after Render restart.",
        "formula": {"3m": 0.40, "6m": 0.30, "9m": 0.20, "12m": 0.10},
        "minimum_candles": 251,
    })
    return True
VCI_SYMBOLS_URL = "https://trading.vietcap.com.vn/api/price/symbols/getAll"
VCI_PRICE_URL = "https://trading.vietcap.com.vn/api/price/symbols/getList"
VCI_ICB_URL = "https://iq.vietcap.com.vn/api/iq-insight-service/v1/sectors/icb-codes"
VCI_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/140.0.0.0 Safari/537.36"
    ),
    "Accept": "application/json, text/plain, */*",
    "Accept-Language": "vi-VN,vi;q=0.9,en-US;q=0.8,en;q=0.7",
    "Referer": "https://trading.vietcap.com.vn/",
    "Origin": "https://trading.vietcap.com.vn",
}
# IMPORTANT: On Render, mount a Persistent Disk at /var/data.
# The environment variable can override this path if your disk uses another mount.
# GitHub checkpoint storage: compatible with Render Free (no persistent disk required).
# Configure GITHUB_TOKEN in Render. These defaults match the Investment OS repository.
GITHUB_REPO_OWNER = os.getenv("GITHUB_REPO_OWNER", "lavantuncktgt-arch").strip()
GITHUB_REPO_NAME = os.getenv("GITHUB_REPO_NAME", "investment-os-gateway").strip()
GITHUB_BRANCH = os.getenv("GITHUB_BRANCH", "main").strip()
GITHUB_CHECKPOINT_PATH = os.getenv(
    "GITHUB_CHECKPOINT_PATH", "data/rs_batch_v4_checkpoint.json.gz"
).strip()
GITHUB_API_BASE = "https://api.github.com"
def _github_contents_request(method, body=None):
    """Call GitHub Contents API without exposing the token in errors/logs."""
    token = os.getenv("GITHUB_TOKEN", "").strip()
    if not token:
        return None, "GITHUB_TOKEN is not configured"
    url = (
        f"{GITHUB_API_BASE}/repos/{GITHUB_REPO_OWNER}/{GITHUB_REPO_NAME}"
        f"/contents/{GITHUB_CHECKPOINT_PATH}"
    )
    headers = {
        "Authorization": f"Bearer {token}",
        "Accept": "application/vnd.github+json",
        "X-GitHub-Api-Version": "2022-11-28",
        "User-Agent": "Investment-OS-Gateway",
    }
    data = None
    if body is not None:
        headers["Content-Type"] = "application/json"
        data = json.dumps(body).encode("utf-8")
    request = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(request, timeout=20) as response:
            raw = response.read()
            return (json.loads(raw.decode("utf-8")) if raw else {}), None
    except urllib.error.HTTPError as exc:
        # Preserve the HTTP method and GitHub's safe message; never expose headers/token.
        try:
            raw_error = exc.read().decode("utf-8", errors="replace")
            parsed_error = json.loads(raw_error) if raw_error else {}
            api_message = str(parsed_error.get("message", ""))[:180]
        except Exception:
            api_message = ""
        if exc.code == 404 and method in ("GET", "DELETE"):
            return None, "HTTP 404"
        detail = f"GitHub API HTTP {exc.code} ({method})"
        if api_message:
            detail += f": {api_message}"
        return None, detail
    except Exception as exc:
        return None, f"GitHub API request failed ({method}): {type(exc).__name__}"
def _github_preflight():
    """Verify that the configured token can read the repository and target branch."""
    token = os.getenv("GITHUB_TOKEN", "").strip()
    if not token:
        return "GITHUB_TOKEN is not configured"
    headers = {
        "Authorization": f"Bearer {token}",
        "Accept": "application/vnd.github+json",
        "X-GitHub-Api-Version": "2022-11-28",
        "User-Agent": "Investment-OS-Gateway",
    }
    checks = (
        (f"{GITHUB_API_BASE}/repos/{GITHUB_REPO_OWNER}/{GITHUB_REPO_NAME}", "repository"),
        (f"{GITHUB_API_BASE}/repos/{GITHUB_REPO_OWNER}/{GITHUB_REPO_NAME}/branches/{GITHUB_BRANCH}", "branch"),
    )
    for url, label in checks:
        request = urllib.request.Request(url, headers=headers, method="GET")
        try:
            with urllib.request.urlopen(request, timeout=20) as response:
                response.read()
        except urllib.error.HTTPError as exc:
            try:
                raw = exc.read().decode("utf-8", errors="replace")
                parsed = json.loads(raw) if raw else {}
                message = str(parsed.get("message", ""))[:180]
            except Exception:
                message = ""
            detail = f"GitHub preflight {label} failed: HTTP {exc.code}"
            if message:
                detail += f": {message}"
            if exc.code == 404 and label == "repository":
                detail += (
                    ". GitHub cannot see this repository with the token supplied by Render. "
                    "Recheck that Render GITHUB_TOKEN is the active fine-grained token "
                    "authorized for this exact repository, and that owner/repository values match."
                )
            elif exc.code == 404 and label == "branch":
                detail += (
                    f". Repository is visible, but branch '{GITHUB_BRANCH}' was not found. "
                    "Set GITHUB_BRANCH to the repository's actual default branch."
                )
            elif exc.code == 401:
                detail += ". The Render token is invalid, expired, or revoked."
            elif exc.code == 403:
                detail += ". The Render token lacks permission to read this repository."
            return detail
        except Exception as exc:
            return f"GitHub preflight {label} request failed: {type(exc).__name__}"
    return None
def _save_rs_checkpoint(all_results):
    """Persist the finalized RS result set to the configured GitHub repository."""
    if not all_results:
        RS_CACHE["storage_mode"] = "GITHUB_CHECKPOINT"
        RS_CACHE["checkpoint_persisted"] = False
        RS_CACHE["checkpoint_error"] = None
        return True
    token_error = _github_preflight()
    if token_error:
        RS_CACHE["checkpoint_persisted"] = False
        RS_CACHE["checkpoint_error"] = token_error
        RS_CACHE["storage_mode"] = "GITHUB_CHECKPOINT"
        RS_CACHE["storage_note"] = "Configure GITHUB_TOKEN in Render to persist RS data."
        return False
    payload = {
        "schema_version": 1,
        "saved_at": time.time(),
        "ranking_status": RS_CACHE.get("ranking_status"),
        "status": RS_CACHE.get("status"),
        "requested_symbols": RS_CACHE.get("requested_symbols", 0),
        "days": RS_CACHE.get("days", 600),
        "concurrency": RS_CACHE.get("concurrency", 8),
        "batch_size": RS_CACHE.get("batch_size", 50),
        "symbols": RS_CACHE.get("symbols", []),
        "results": all_results,
        "formula": {"3m": 0.40, "6m": 0.30, "9m": 0.20, "12m": 0.10},
        "minimum_candles": 251,
    }
    try:
        raw = json.dumps(payload, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
        compressed = gzip.compress(raw)
        encoded = base64.b64encode(compressed).decode("ascii")
        existing, get_error = _github_contents_request("GET")
        if get_error not in (None, "HTTP 404"):
            raise RuntimeError(get_error)
        body = {
            "message": "Save finalized Investment OS RS checkpoint",
            "content": encoded,
            "branch": GITHUB_BRANCH,
        }
        if existing and existing.get("sha"):
            body["sha"] = existing["sha"]
        saved, put_error = _github_contents_request("PUT", body)
        if put_error:
            raise RuntimeError(put_error)
        RS_CACHE["checkpoint_persisted"] = True
        RS_CACHE["checkpoint_saved_at"] = payload["saved_at"]
        RS_CACHE["checkpoint_error"] = None
        RS_CACHE["storage_mode"] = "GITHUB_CHECKPOINT"
        RS_CACHE["storage_note"] = "Final RS results are stored in GitHub and can be restored after Render restart."
        return True
    except Exception as exc:
        RS_CACHE["checkpoint_persisted"] = False
        RS_CACHE["checkpoint_error"] = str(exc)[:240]
        RS_CACHE["storage_mode"] = "GITHUB_CHECKPOINT"
        RS_CACHE["storage_note"] = "RS remains in RAM until GitHub checkpoint succeeds."
        return False
def _restore_rs_checkpoint():
    """Compatibility wrapper: restore finalized RS from Neon, never GitHub."""
    if RS_CACHE.get("ranking_status") == "FINAL" and RS_CACHE.get("by_symbol"):
        return True
    try:
        return _load_final_run_into_cache(_db_restore_latest_final())
    except Exception as exc:
        RS_CACHE["checkpoint_persisted"] = False
        RS_CACHE["checkpoint_error"] = f"Neon restore failed: {type(exc).__name__}: {str(exc)[:180]}"
        RS_CACHE["storage_mode"] = "NEON_POSTGRES"
        return False
def _delete_rs_checkpoint():
    """Delete the remote checkpoint when the user explicitly resets RS."""
    existing, error = _github_contents_request("GET")
    if error == "HTTP 404":
        return True
    if error or not existing or not existing.get("sha"):
        return False
    _, delete_error = _github_contents_request("DELETE", {
        "message": "Delete Investment OS RS checkpoint",
        "sha": existing["sha"],
        "branch": GITHUB_BRANCH,
    })
    return delete_error is None
def _float(value, default=0.0):
    try:
        return float(value)
    except (TypeError, ValueError):
        return default
def _sma(values, period):
    if len(values) < period:
        return None
    return sum(values[-period:]) / period
def _ema_series(values, period):
    if len(values) < period:
        return []
    seed = sum(values[:period]) / period
    result = [seed]
    multiplier = 2 / (period + 1)
    ema = seed
    for value in values[period:]:
        ema = (value - ema) * multiplier + ema
        result.append(ema)
    return result
def _macd(values, fast=12, slow=26, signal=9):
    if len(values) < slow:
        return None, None, None
    slow_ema = _ema_series(values, slow)
    fast_ema = _ema_series(values, fast)
    if not slow_ema or not fast_ema:
        return None, None, None
    offset = len(fast_ema) - len(slow_ema)
    fast_aligned = fast_ema[offset:]
    macd_series = [
        fast_aligned[i] - slow_ema[i]
        for i in range(len(slow_ema))
    ]
    if len(macd_series) < signal:
        return None, None, None
    signal_series = _ema_series(macd_series, signal)
    if not signal_series:
        return None, None, None
    macd_value = macd_series[-1]
    signal_value = signal_series[-1]
    histogram = macd_value - signal_value
    return macd_value, signal_value, histogram
def _market_snapshot(candles):
    if not candles:
        return {
            "close": None,
            "ma20": None,
            "ma50": None,
            "volume": None,
            "volume_ma20": None,
            "macd": None,
            "signal": None,
            "histogram": None,
            "data_points": 0,
        }
    candles = sorted(
        candles,
        key=lambda x: x.get("time", 0),
    )
    closes = [_float(x.get("close")) for x in candles]
    volumes = [_float(x.get("volume")) for x in candles]
    macd_value, signal_value, histogram = _macd(closes)
    return {
        "close": closes[-1],
        "ma20": _sma(closes, 20),
        "ma50": _sma(closes, 50),
        "volume": volumes[-1],
        "volume_ma20": _sma(volumes, 20),
        "macd": macd_value,
        "signal": signal_value,
        "histogram": histogram,
        "data_points": len(candles),
    }
def _extract_volume(item):
    """
    VCI raw price-board data stores the session's accumulated
    traded volume inside matchPrice.accumulatedVolume.
    Use that field first, then fall back to other known fields.
    """
    if not isinstance(item, dict):
        return 0.0, "not_found"
    match = item.get("matchPrice") or {}
    if isinstance(match, dict):
        for key in (
            "accumulatedVolume",
            "accumulated_volume",
            "totalVolume",
            "total_volume",
            "tradedVolume",
            "traded_volume",
            "matchVolume",
            "matchVol",
            "volume",
        ):
            if key not in match:
                continue
            value = _float(match.get(key), -1)
            if value > 0:
                return value, f"matchPrice.{key}"
    for key in (
        "accumulatedVolume",
        "accumulated_volume",
        "totalVolume",
        "total_volume",
        "tradedVolume",
        "traded_volume",
        "volume",
    ):
        if key not in item:
            continue
        value = _float(item.get(key), -1)
        if value > 0:
            return value, key
    return 0.0, "not_found"
def _extract_stock_row(item):
    if not isinstance(item, dict):
        return None
    listing = item.get("listingInfo") or {}
    match = item.get("matchPrice") or {}
    symbol = (
        listing.get("symbol")
        or listing.get("ticker")
        or item.get("symbol")
    )
    ref = _float(
        listing.get("refPrice")
        or listing.get("referencePrice")
        or listing.get("reference_price")
    )
    price = _float(
        match.get("matchPrice")
        or match.get("match_price")
        or item.get("matchPriceValue")
    )
    volume, volume_source = _extract_volume(item)
    if not symbol or ref <= 0 or price <= 0:
        return None
    return {
        "symbol": symbol,
        "price": price,
        "change_pct": round((price / ref - 1) * 100, 2),
        "volume": int(volume),
        "volume_source": volume_source,
    }
async def _load_vci_stock_prices():
    async with httpx.AsyncClient(timeout=60) as client:
        universe_response = await client.get(
            VCI_SYMBOLS_URL,
            headers=VCI_HEADERS,
        )
        if not universe_response.is_success:
            return {
                "error": (
                    "getAll failed: "
                    f"HTTP {universe_response.status_code}"
                )
            }
        universe = universe_response.json()
        universe_items = universe if isinstance(universe, list) else (universe.get("data", []) if isinstance(universe, dict) else [])
        if isinstance(universe, dict):
            universe = universe.get("data", [])
        if not isinstance(universe, list):
            universe = []
        symbols = []
        for item in universe:
            if not isinstance(item, dict):
                continue
            if item.get("type") != "STOCK":
                continue
            if item.get("board") not in ["HSX", "HNX", "UPCOM"]:
                continue
            symbol = item.get("symbol")
            if symbol:
                symbols.append(symbol)
        symbols = list(dict.fromkeys(symbols))
        prices = []
        batch_size = 50
        total_batches = (
            len(symbols) + batch_size - 1
        ) // batch_size
        successful_batches = 0
        failed_batches = 0
        failed_batch_details = []
        for i in range(
            0,
            len(symbols),
            batch_size,
        ):
            batch = symbols[i:i + batch_size]
            try:
                response = await client.post(
                    VCI_PRICE_URL,
                    headers=VCI_HEADERS,
                    json={"symbols": batch},
                )
                if not response.is_success:
                    failed_batches += 1
                    failed_batch_details.append({
                        "batch_start": i,
                        "status": response.status_code,
                    })
                    continue
                data = response.json()
                if isinstance(data, dict):
                    data = data.get("data", [])
                if not isinstance(data, list):
                    data = []
                prices.extend(data)
                successful_batches += 1
            except Exception as exc:
                failed_batches += 1
                failed_batch_details.append({
                    "batch_start": i,
                    "error": str(exc),
                })
    return {
        "symbols": symbols,
        "prices": prices,
        "universe_items": universe_items,
        "total_batches": total_batches,
        "successful_batches": successful_batches,
        "failed_batches": failed_batches,
        "failed_batch_details": failed_batch_details,
    }
async def _load_vci_icb_mapping(client, level=2):
    """Load ICB code -> Vietnamese industry name mapping from VCI."""
    try:
        response = await client.get(
            VCI_ICB_URL,
            headers=VCI_HEADERS,
        )
        if not response.is_success:
            return {
                "status": "ERROR",
                "error": f"icb-codes failed: HTTP {response.status_code}",
                "mapping": {},
                "rows": 0,
            }
        payload = response.json()
        rows = payload.get("data", []) if isinstance(payload, dict) else []
        if not isinstance(rows, list):
            rows = []
        mapping = {}
        for item in rows:
            if not isinstance(item, dict):
                continue
            item_level = item.get("icbLevel")
            try:
                item_level = int(item_level)
            except (TypeError, ValueError):
                continue
            if item_level != level:
                continue
            code = item.get("name")
            name = item.get("viSector") or item.get("enSector")
            if code is None or not name:
                continue
            mapping[str(code).strip()] = str(name).strip()
        if not mapping:
            return {
                "status": "ERROR",
                "error": f"No ICB mapping found at level {level}",
                "mapping": {},
                "rows": len(rows),
            }
        return {
            "status": "OK",
            "error": None,
            "mapping": mapping,
            "rows": len(rows),
        }
    except Exception as exc:
        return {
            "status": "ERROR",
            "error": str(exc),
            "mapping": {},
            "rows": 0,
        }
def _extract_icb_code(item):
    if not isinstance(item, dict):
        return None
    for key in ("icbCode2", "icb_code2", "icbCode"):
        value = item.get(key)
        if value is not None and str(value).strip():
            return str(value).strip()
    return None
@app.get("/groups")
async def groups(
    level: int = Query(
        2,
        ge=1,
        le=4,
        description="Cấp ICB dùng để gom nhóm ngành; mặc định cấp 2",
    ),
    top_n: int = Query(
        5,
        ge=3,
        le=10,
        description="Số nhóm mạnh/yếu trả về ở phần tóm tắt",
    ),
    leaders_per_group: int = Query(
        3,
        ge=1,
        le=5,
        description="Số cổ phiếu dẫn đầu mỗi nhóm",
    ),
):
    """
    Group V2:
    - Aggregate breadth by ICB group.
    - Rank strong and weak groups.
    - Link each group to its leading stocks.
    - Keep the output factual; interpretation remains with ORCHESTRATOR.
    """
    data = await _load_vci_stock_prices()
    if "error" in data:
        return {
            "source": "VCI",
            "status": "ERROR",
            "error": data["error"],
        }
    async with httpx.AsyncClient(timeout=30) as client:
        icb = await _load_vci_icb_mapping(client, level=level)
    mapping = icb["mapping"]
    groups_data = {}
    mapped_symbols = 0
    unmapped_symbols = 0
    # Build symbol -> ICB code from the original getAll universe.
    universe_items = data.get("universe_items", [])
    symbol_to_code = {}
    for item in universe_items:
        if not isinstance(item, dict):
            continue
        symbol = item.get("symbol")
        code = _extract_icb_code(item)
        if symbol and code:
            symbol_to_code[str(symbol).upper()] = code
    # Parse price-board data once and attach each stock to its group.
    all_stocks = []
    for item in data["prices"]:
        row = _extract_stock_row(item)
        if not row:
            continue
        symbol = str(row["symbol"]).upper()
        code = symbol_to_code.get(symbol)
        if not code:
            unmapped_symbols += 1
            continue
        group_name = mapping.get(code)
        mapping_source = "VCI_ICB"
        if not group_name:
            group_name = f"ICB {code}"
            mapping_source = "ICB_CODE_FALLBACK"
        row["icb_code"] = code
        row["group"] = group_name
        row["mapping_source"] = mapping_source
        all_stocks.append(row)
        mapped_symbols += 1
        if group_name not in groups_data:
            groups_data[group_name] = {
                "group": group_name,
                "icb_code": code,
                "stocks": 0,
                "advances": 0,
                "declines": 0,
                "unchanged": 0,
                "strong_advances_5pct": 0,
                "strong_declines_5pct": 0,
                "leaders": [],
                "total_volume": 0,
                "avg_change_pct_sum": 0.0,
            }
        group = groups_data[group_name]
        group["stocks"] += 1
        group["total_volume"] += row["volume"]
        group["avg_change_pct_sum"] += row["change_pct"]
        change_pct = row["change_pct"]
        if change_pct > 0:
            group["advances"] += 1
        elif change_pct < 0:
            group["declines"] += 1
        else:
            group["unchanged"] += 1
        if change_pct >= 5:
            group["strong_advances_5pct"] += 1
        elif change_pct <= -5:
            group["strong_declines_5pct"] += 1
        group["leaders"].append(row)
    result = []
    for group in groups_data.values():
        stocks = group["stocks"]
        group["advance_ratio"] = round(
            group["advances"] / stocks * 100,
            2,
        ) if stocks else 0
        group["decline_ratio"] = round(
            group["declines"] / stocks * 100,
            2,
        ) if stocks else 0
        group["breadth_score"] = round(
            (group["advances"] - group["declines"]) / stocks * 100,
            2,
        ) if stocks else 0
        group["avg_change_pct"] = round(
            group["avg_change_pct_sum"] / stocks,
            2,
        ) if stocks else 0
        group["volume_total"] = int(group.pop("total_volume", 0))
        group.pop("avg_change_pct_sum", None)
        # Leader ranking is deliberately simple and transparent:
        # price strength first, then traded volume.
        leaders = sorted(
            group.pop("leaders", []),
            key=lambda x: (
                x["change_pct"],
                x["volume"],
            ),
            reverse=True,
        )[:leaders_per_group]
        group["leaders"] = [
            {
                "symbol": stock["symbol"],
                "change_pct": stock["change_pct"],
                "volume": stock["volume"],
                "volume_source": stock["volume_source"],
            }
            for stock in leaders
        ]
        if group["breadth_score"] >= 25:
            group["strength"] = "STRONG"
        elif group["breadth_score"] >= 10:
            group["strength"] = "POSITIVE"
        elif group["breadth_score"] <= -25:
            group["strength"] = "WEAK"
        elif group["breadth_score"] <= -10:
            group["strength"] = "NEGATIVE"
        else:
            group["strength"] = "NEUTRAL"
        result.append(group)
    # Rank groups by breadth first, then average price change.
    result.sort(
        key=lambda x: (
            x["breadth_score"],
            x["avg_change_pct"],
            x["advance_ratio"],
            x["stocks"],
        ),
        reverse=True,
    )
    for rank, group in enumerate(result, start=1):
        group["rank"] = rank
    strong_groups = [
        group for group in result
        if group["breadth_score"] > 0
    ][:top_n]
    weak_groups = sorted(
        [
            group for group in result
            if group["breadth_score"] < 0
        ],
        key=lambda x: (
            x["breadth_score"],
            x["avg_change_pct"],
        ),
    )[:top_n]
    # Compact summaries are intended for the ORCHESTRATOR.
    top_strong_groups = [
        {
            "rank": group["rank"],
            "group": group["group"],
            "icb_code": group["icb_code"],
            "stocks": group["stocks"],
            "advance_ratio": group["advance_ratio"],
            "decline_ratio": group["decline_ratio"],
            "breadth_score": group["breadth_score"],
            "avg_change_pct": group["avg_change_pct"],
            "strength": group["strength"],
            "leaders": group["leaders"],
        }
        for group in strong_groups
    ]
    top_weak_groups = [
        {
            "rank": group["rank"],
            "group": group["group"],
            "icb_code": group["icb_code"],
            "stocks": group["stocks"],
            "advance_ratio": group["advance_ratio"],
            "decline_ratio": group["decline_ratio"],
            "breadth_score": group["breadth_score"],
            "avg_change_pct": group["avg_change_pct"],
            "strength": group["strength"],
            "leaders": group["leaders"],
        }
        for group in weak_groups
    ]
    return {
        "source": "VCI",
        "status": "OK",
        "version": "2.0",
        "icb_level": level,
        "mapping_status": icb["status"],
        "mapping_rows": icb["rows"],
        "mapping_error": icb["error"],
        "universe": len(data["symbols"]),
        "total_batches": data["total_batches"],
        "successful_batches": data["successful_batches"],
        "failed_batches": data["failed_batches"],
        "priced_stocks": sum(
            1 for item in data["prices"] if _extract_stock_row(item)
        ),
        "mapped_symbols": mapped_symbols,
        "unmapped_symbols": unmapped_symbols,
        "groups_count": len(result),
        "top_strong_groups": top_strong_groups,
        "top_weak_groups": top_weak_groups,
        "groups": result,
        "failed_batch_details": data["failed_batch_details"],
    }
@app.get("/health")
def health():
    return {
        "status": "ok",
        "service": "Investment OS Data Gateway",
        "version": "1.0.0",
    }
@app.get("/ohlcv")
async def ohlcv(
    symbol: str = Query(
        ...,
        description="Mã cổ phiếu hoặc chỉ số",
    ),
    market: str = Query(
        "stock",
        description="stock | index | derivative",
    ),
    resolution: str = Query(
        "1D",
        description="1D | 60 | 30 | 15 | 5 | 1",
    ),
    days: int = Query(
        30,
        description="Số ngày dữ liệu",
    ),
):
    candles = await fetch_dnse_ohlcv(
        symbol=symbol.upper(),
        market=market,
        resolution=resolution,
        days=days,
    )
    return {
        "symbol": symbol.upper(),
        "market": market,
        "resolution": resolution,
        "source": "DNSE",
        "count": len(candles),
        "candles": candles,
    }
@app.get("/market")
async def market():
    vnindex_daily = await fetch_dnse_ohlcv(
        symbol="VNINDEX",
        market="index",
        resolution="1D",
        days=180,
    )
    vn30_daily = await fetch_dnse_ohlcv(
        symbol="VN30",
        market="index",
        resolution="1D",
        days=180,
    )
    return {
        "source": "DNSE",
        "resolution": "1D",
        "vnindex": _market_snapshot(vnindex_daily),
        "vn30": _market_snapshot(vn30_daily),
    }
@app.get("/breadth")
async def breadth():
    data = await _load_vci_stock_prices()
    if "error" in data:
        return {
            "source": "VCI",
            "status": "ERROR",
            "error": data["error"],
        }
    prices = data["prices"]
    advances = 0
    declines = 0
    unchanged = 0
    strong_advances = 0
    strong_declines = 0
    priced_stocks = 0
    for item in prices:
        row = _extract_stock_row(item)
        if not row:
            continue
        priced_stocks += 1
        change_pct = row["change_pct"]
        if change_pct > 0:
            advances += 1
        elif change_pct < 0:
            declines += 1
        else:
            unchanged += 1
        if change_pct >= 5:
            strong_advances += 1
        elif change_pct <= -5:
            strong_declines += 1
    return {
        "source": "VCI",
        "status": "OK",
        "universe": len(data["symbols"]),
        "total_batches": data["total_batches"],
        "successful_batches": data["successful_batches"],
        "failed_batches": data["failed_batches"],
        "symbols_received": len(prices),
        "priced_stocks": priced_stocks,
        "advances": advances,
        "declines": declines,
        "unchanged": unchanged,
        "strong_advances_5pct": strong_advances,
        "strong_declines_5pct": strong_declines,
        "failed_batch_details": data["failed_batch_details"],
    }
# ---------------------------------------------------------------------------
# RS O'NEIL ENGINE CACHE
# ---------------------------------------------------------------------------
RS_CACHE = {
    "status": "EMPTY",
    "ranking_status": "NOT_READY",
    "started_at": None,
    "finished_at": None,
    "elapsed_ms": None,
    "requested_symbols": 0,
    "processed_symbols": 0,
    "successful_symbols": 0,
    "eligible_symbols": 0,
    "empty_symbols": 0,
    "insufficient_history_symbols": 0,
    "failed_symbols": 0,
    "days": 600,
    "concurrency": 8,
    "batch_size": 50,
    "current_batch": 0,
    "completed_batches": 0,
    "total_batches": 0,
    "last_batch_status": None,
    "checkpoint_saved_at": None,
    "formula": {
        "3m": 0.40,
        "6m": 0.30,
        "9m": 0.20,
        "12m": 0.10,
    },
    "minimum_candles": 251,
    "rows": [],
    "by_symbol": {},
    "errors": [],
    "history_counts": [],
}
def _period_return(closes, sessions):
    """Percentage change in price over the requested trailing sessions."""
    if len(closes) <= sessions:
        return None
    start_price = _float(closes[-1 - sessions])
    end_price = _float(closes[-1])
    if start_price <= 0 or end_price <= 0:
        return None
    return (end_price / start_price - 1) * 100
def _oneil_price_score(candles):
    """
    Investment OS RS price score, using trailing cumulative price change.
    The requested horizons are independent trailing windows:
      3 months  = price % change over the latest ~63 trading sessions
      6 months  = price % change over the latest ~126 trading sessions
      9 months  = price % change over the latest ~189 trading sessions
      12 months = price % change over the latest ~250 trading sessions
    Weighted P_Score:
      3m  40%
      6m  30%
      9m  20%
      12m 10%
    Minimum history is >250 valid daily candles (>=251), so the full
    12-month trailing return can be calculated. VN-Index is NOT used
    inside the stock RS formula.
    """
    candles = [
        item for item in candles
        if isinstance(item, dict) and _float(item.get("close")) > 0
    ]
    candles = sorted(candles, key=lambda x: x.get("time", 0))
    if len(candles) < 251:
        return None
    closes = [_float(item.get("close")) for item in candles]
    r3 = _period_return(closes, 63)
    r6 = _period_return(closes, 126)
    r9 = _period_return(closes, 189)
    r12 = _period_return(closes, 250)
    if any(value is None for value in (r3, r6, r9, r12)):
        return None
    p_score = (
        0.40 * r3
        + 0.30 * r6
        + 0.20 * r9
        + 0.10 * r12
    )
    return {
        "return_3m_pct": round(r3, 2),
        "return_6m_pct": round(r6, 2),
        "return_9m_pct": round(r9, 2),
        "return_12m_pct": round(r12, 2),
        "p_score": round(p_score, 4),
        "candles": len(candles),
        "first_time": candles[0].get("time"),
        "last_time": candles[-1].get("time"),
    }
def _assign_rs_ratings(rows):
    """
    Convert P_Score cross-section into RS Rating 1-99.
    Highest P_Score receives 99; lowest receives 1.
    """
    ranked = sorted(rows, key=lambda x: x["p_score"])
    n = len(ranked)
    if n == 0:
        return []
    if n == 1:
        ranked[0]["rs_rating"] = 99
        ranked[0]["rs_percentile"] = 100.0
        return ranked
    # Average percentile for exact P_Score ties.
    i = 0
    while i < n:
        j = i
        while (
            j + 1 < n
            and ranked[j + 1]["p_score"] == ranked[i]["p_score"]
        ):
            j += 1
        avg_rank_zero_based = (i + j) / 2
        percentile = avg_rank_zero_based / (n - 1) * 100
        rating = int(round(1 + percentile / 100 * 98))
        rating = max(1, min(99, rating))
        for k in range(i, j + 1):
            ranked[k]["rs_percentile"] = round(percentile, 2)
            ranked[k]["rs_rating"] = rating
        i = j + 1
    return sorted(
        ranked,
        key=lambda x: (
            x["rs_rating"],
            x["p_score"],
        ),
        reverse=True,
    )
async def _fetch_rs_history_one(symbol, semaphore, days):
    async with semaphore:
        started = time.perf_counter()
        try:
            candles = await fetch_dnse_ohlcv(
                symbol=symbol,
                market="stock",
                resolution="1D",
                days=days,
            )
            candles = candles if isinstance(candles, list) else []
            score = _oneil_price_score(candles)
            return {
                "symbol": symbol,
                "status": (
                    "ELIGIBLE"
                    if score is not None
                    else ("INSUFFICIENT_HISTORY" if candles else "EMPTY")
                ),
                "count": len(candles),
                "score": score,
                "elapsed_ms": round(
                    (time.perf_counter() - started) * 1000,
                    1,
                ),
            }
        except Exception as exc:
            return {
                "symbol": symbol,
                "status": "ERROR",
                "count": 0,
                "score": None,
                "elapsed_ms": round(
                    (time.perf_counter() - started) * 1000,
                    1,
                ),
                "error": str(exc),
            }
# Leaders V7: same-stock traded-value proxy (price x volume), not market percentile.
# The proxy is NOT exact exchange turnover. Never label it as exact GTGD.
from datetime import datetime, timezone, timedelta, date
_VALUE10_CACHE = OrderedDict()
_VALUE10_CACHE_MAX_ITEMS = 300
_VALUE10_TTL_SECONDS = 900
_VALUE10_ERROR_TTL_SECONDS = 60
_VN_TZ = timezone(timedelta(hours=7))
def _candle_session_date(candle):
    raw = candle.get("time")
    if isinstance(raw, (int, float)):
        stamp = float(raw)
        if stamp > 1e11:
            stamp /= 1000
        try:
            return datetime.fromtimestamp(stamp, tz=_VN_TZ).date()
        except (ValueError, OverflowError, OSError):
            return None
    if isinstance(raw, str):
        try:
            return datetime.fromisoformat(raw.replace("Z", "+00:00")).date()
        except ValueError:
            return None
    return None
def _value10_cache_set(symbol, value):
    """Store one liquidity-history result in a bounded cache."""
    _VALUE10_CACHE[symbol] = (time.monotonic(), value)
    _VALUE10_CACHE.move_to_end(symbol)
    while len(_VALUE10_CACHE) > _VALUE10_CACHE_MAX_ITEMS:
        _VALUE10_CACHE.popitem(last=False)
 
 
async def _get_previous_10_session_value(symbol, semaphore):
    now = time.monotonic()
    cached = _VALUE10_CACHE.get(symbol)
    if cached:
        cached_at, cached_value = cached
        ttl = _VALUE10_TTL_SECONDS if cached_value is not None else _VALUE10_ERROR_TTL_SECONDS
        if now - cached_at < ttl:
            _VALUE10_CACHE.move_to_end(symbol)
            return cached_value
 
    try:
        async with semaphore:
            candles = await asyncio.wait_for(
                fetch_dnse_ohlcv(
                    symbol=symbol,
                    market="stock",
                    resolution="1D",
                    days=40,
                ),
                timeout=25,
            )
 
        today = datetime.now(_VN_TZ).date()
        by_date = {}
        for candle in candles if isinstance(candles, list) else []:
            if not isinstance(candle, dict):
                continue
            session_date = _candle_session_date(candle)
            close = _float(candle.get("close"))
            volume = _float(candle.get("volume"), -1)
            # Exclude today's (potentially unfinished) candle, future and malformed data.
            if session_date is None or session_date >= today or close <= 0 or volume < 0:
                continue
            by_date[session_date] = close * volume
 
        values = [by_date[d] for d in sorted(by_date)[-10:]]
        result = sum(values) / 10 if len(values) == 10 else None
        _value10_cache_set(symbol, result)
        return result
    except Exception:
        _value10_cache_set(symbol, None)
        return None
 
 
@app.get("/leaders")
async def leaders(
    top_n: int = Query(20, ge=5, le=50, description="Số cổ phiếu dẫn dắt trả về"),
    min_value_billion: float = Query(10, ge=0, description="GTGD ước tính bình quân 10 phiên trước, tỷ VND"),
    min_price: float = Query(10000, ge=0, description="Thị giá tối thiểu, VND"),
):
    """Leaders = 60% normalized RS + 40% own-history liquidity ratio.
 
    Filter by existing RS and minimum price BEFORE requesting DNSE history.
    This avoids unnecessary upstream requests while preserving the score.
    Liquidity uses estimated price*volume, not exact exchange turnover.
    """
    if not RS_CACHE.get("by_symbol"):
        _restore_rs_checkpoint()
 
    if RS_CACHE.get("status") not in ("OK", "PARTIAL") or RS_CACHE.get("ranking_status") != "FINAL":
        return {
            "source": "Investment OS",
            "status": "DATA_INSUFFICIENT",
            "version": "LEADER_V8_3_PREFILTER_RS60_VALUE_RATIO40_NEON",
            "reason": "RS cache is not ready",
            "next": "Check /rs-status",
        }
 
    data = await _load_vci_stock_prices()
    if "error" in data:
        return {"source": "VCI", "status": "ERROR", "error": data["error"]}
 
    stocks = []
    for item in data.get("prices", []):
        row = _extract_stock_row(item)
        if row:
            row["symbol"] = str(row["symbol"]).upper()
            stocks.append(row)
 
    rs_map = RS_CACHE.get("by_symbol", {})
    diagnostics = {
        "priced_stocks": len(stocks),
        "missing_rs": 0,
        "missing_or_insufficient_history": 0,
        "below_min_price": 0,
        "below_min_average_value": 0,
        "passed_all_filters": 0,
        "history_candidates": 0,
    }
 
    # Critical optimization: discard stocks that cannot qualify BEFORE
    # making any DNSE history request. Scoring rules remain unchanged.
    candidates = []
    for stock in stocks:
        rs_row = rs_map.get(stock["symbol"])
        if not rs_row:
            diagnostics["missing_rs"] += 1
            continue
        if stock["price"] < min_price:
            diagnostics["below_min_price"] += 1
            continue
        candidates.append((stock, rs_row))
 
    diagnostics["history_candidates"] = len(candidates)
    history_concurrency = 4
    history_batch_size = 10
    semaphore = asyncio.Semaphore(history_concurrency)
    eligible = []
 
    for offset in range(0, len(candidates), history_batch_size):
        batch = candidates[offset:offset + history_batch_size]
        averages = await asyncio.gather(*(
            _get_previous_10_session_value(stock["symbol"], semaphore)
            for stock, _ in batch
        ))
 
        for (stock, rs_row), average in zip(batch, averages):
            if average is None or average <= 0:
                diagnostics["missing_or_insufficient_history"] += 1
                continue
            if average < min_value_billion * 1_000_000_000:
                diagnostics["below_min_average_value"] += 1
                continue
 
            # Current value and history both use price*volume proxy, in VND.
            # Do not convert volume units without verified upstream schema.
            current_value = stock["price"] * stock["volume"]
            ratio = current_value / average
            liquidity_score = min(100.0, 50.0 * ratio)
            rs_rating = rs_row["rs_rating"]
            rs_score_100 = (rs_rating - 1) / 98 * 100
            leader_score = 0.60 * rs_score_100 + 0.40 * liquidity_score
 
            eligible.append({
                "symbol": stock["symbol"],
                "price": stock["price"],
                "change_pct": stock["change_pct"],
                "volume": stock["volume"],
                "current_value_billion_estimated": round(current_value / 1e9, 3),
                "average_previous_10_value_billion_estimated": round(average / 1e9, 3),
                "liquidity_ratio": round(ratio, 4),
                "liquidity_score": round(liquidity_score, 2),
                "rs_rating": rs_rating,
                "rs_score_100": round(rs_score_100, 2),
                "rs_percentile": rs_row.get("rs_percentile"),
                "p_score": rs_row.get("p_score"),
                "return_3m_pct": rs_row.get("return_3m_pct"),
                "return_6m_pct": rs_row.get("return_6m_pct"),
                "return_9m_pct": rs_row.get("return_9m_pct"),
                "return_12m_pct": rs_row.get("return_12m_pct"),
                "leader_score": round(leader_score, 2),
                "current_volume_source": stock.get("volume_source"),
            })
            diagnostics["passed_all_filters"] += 1
 
        del averages
        del batch
 
    eligible.sort(
        key=lambda x: (x["leader_score"], x["rs_rating"], x["liquidity_score"]),
        reverse=True,
    )
 
    return {
        "source": "VCI current quote + DNSE daily OHLCV",
        "status": "OK",
        "version": "LEADER_V8_3_PREFILTER_RS60_VALUE_RATIO40_NEON",
        "weights": {"rs": 0.60, "liquidity": 0.40},
        "group_strength_in_formula": False,
        "liquidity_formula": "min(100, 50 * (current_value / previous_10_session_avg_value))",
        "value_method": "ESTIMATED close_or_match_price_times_volume; NOT exact exchange traded value",
        "warning": "Check VCI and DNSE price/volume units before trusting liquidity ratios; live API units not verified.",
        "screen": {
            "min_price": min_price,
            "min_value_billion": min_value_billion,
            "average_sessions": 10,
            "exclude_current_session": True,
        },
        "priced_stocks": len(stocks),
        "eligible_leader_stocks": len(eligible),
        "top_leaders": eligible[:top_n],
        "diagnostics": diagnostics,
        "history_fetch": {
            "batch_size": history_batch_size,
            "concurrency": history_concurrency,
            "cache_items": len(_VALUE10_CACHE),
            "cache_max_items": _VALUE10_CACHE_MAX_ITEMS,
        },
        "failed_batch_details": data.get("failed_batch_details", []),
    }
async def _load_rs_history_batch(
    symbols,
    days=600,
    concurrency=8,
):
    """Fetch daily history and calculate the RS score for one batch."""
    semaphore = asyncio.Semaphore(max(1, min(concurrency, 20)))
    async def fetch_one(symbol):
        async with semaphore:
            started = time.perf_counter()
            last_error = None
            # Retry each symbol independently so a transient upstream error
            # does not permanently mark the symbol as failed.
            for attempt in range(1, 4):
                try:
                    candles = await asyncio.wait_for(
                        fetch_dnse_ohlcv(
                            symbol=symbol,
                            market="stock",
                            resolution="1D",
                            days=days,
                        ),
                        timeout=35,
                    )
                    candles = candles if isinstance(candles, list) else []
                    candles = [
                        {"time": item.get("time"), "close": _float(item.get("close"))}
                        for item in candles
                        if isinstance(item, dict)
                        and _float(item.get("close")) > 0
                    ]
                    candles.sort(key=lambda x: x.get("time", 0))
                    elapsed_ms = round((time.perf_counter() - started) * 1000, 1)
                    if not candles:
                        return {
                            "symbol": symbol, "status": "EMPTY", "count": 0,
                            "score": None, "first_time": None, "last_time": None,
                            "elapsed_ms": elapsed_ms, "attempts": attempt,
                        }
                    score = _oneil_price_score(candles)
                    return {
                        "symbol": symbol,
                        "status": "ELIGIBLE" if score is not None else "INSUFFICIENT_HISTORY",
                        "count": len(candles),
                        "score": score,
                        "first_time": candles[0].get("time"),
                        "last_time": candles[-1].get("time"),
                        "elapsed_ms": elapsed_ms,
                        "attempts": attempt,
                    }
                except Exception as exc:
                    last_error = f"attempt {attempt}/3: {type(exc).__name__}: {exc}"
                    if attempt < 3:
                        await asyncio.sleep(0.8 * (2 ** (attempt - 1)))
            return {
                "symbol": symbol,
                "status": "ERROR",
                "count": 0,
                "score": None,
                "first_time": None,
                "last_time": None,
                "elapsed_ms": round((time.perf_counter() - started) * 1000, 1),
                "attempts": 3,
                "error": last_error or "Unknown history fetch error",
            }
    return await asyncio.gather(
        *(fetch_one(symbol) for symbol in symbols)
    )
async def _load_vci_symbols_only():
    """Load the eligible stock universe without current prices."""
    async with httpx.AsyncClient(timeout=30) as client:
        response = await client.get(
            VCI_SYMBOLS_URL,
            headers=VCI_HEADERS,
        )
    if not response.is_success:
        return {
            "error": f"getAll failed: HTTP {response.status_code}"
        }
    payload = response.json()
    if isinstance(payload, dict):
        universe = payload.get("data", [])
    elif isinstance(payload, list):
        universe = payload
    else:
        universe = []
    symbols = []
    for item in universe:
        if not isinstance(item, dict):
            continue
        if item.get("type") != "STOCK":
            continue
        if item.get("board") not in ["HSX", "HNX", "UPCOM"]:
            continue
        symbol = item.get("symbol")
        if symbol:
            symbols.append(str(symbol).upper())
    return {"symbols": list(dict.fromkeys(symbols))}
def _build_rs_rows(all_results):
    eligible_rows = []
    for item in all_results:
        if item.get("status") != "ELIGIBLE":
            continue
        score = item.get("score")
        if not score:
            continue
        eligible_rows.append({
            "symbol": item["symbol"],
            "candles": score["candles"],
            "first_time": score["first_time"],
            "last_time": score["last_time"],
            "return_3m_pct": score["return_3m_pct"],
            "return_6m_pct": score["return_6m_pct"],
            "return_9m_pct": score["return_9m_pct"],
            "return_12m_pct": score["return_12m_pct"],
            "p_score": score["p_score"],
        })
    return _assign_rs_ratings(eligible_rows)
async def _initialize_rs_batch_run(days=600, concurrency=8, limit=100, batch_size=50):
    """Initialize a manual, request-driven RS Batch V5 run."""
    global RS_CACHE
    universe = await _load_vci_symbols_only()
    if "error" in universe:
        raise RuntimeError(universe["error"])
    symbols = universe.get("symbols", [])
    if limit and limit > 0:
        symbols = symbols[:limit]
    if not symbols:
        raise RuntimeError("No eligible stock symbols found")
    batches = [
        symbols[i:i + batch_size]
        for i in range(0, len(symbols), batch_size)
    ]
    RS_CACHE = {
        "status": "READY_FOR_BATCH",
        "ranking_status": "NOT_READY",
        "started_at": time.time(),
        "finished_at": None,
        "elapsed_ms": None,
        "requested_symbols": len(symbols),
        "processed_symbols": 0,
        "successful_symbols": 0,
        "eligible_symbols": 0,
        "empty_symbols": 0,
        "insufficient_history_symbols": 0,
        "failed_symbols": 0,
        "days": days,
        "concurrency": concurrency,
        "batch_size": batch_size,
        "current_batch": 0,
        "completed_batches": 0,
        "total_batches": len(batches),
        "last_batch_status": None,
        "checkpoint_saved_at": None, "checkpoint_persisted": False, "checkpoint_error": None,
        "formula": {"3m": 0.40, "6m": 0.30, "9m": 0.20, "12m": 0.10},
        "minimum_candles": 251,
        "symbols": symbols,
        "rows": [],
        "by_symbol": {},
        "errors": [],
        "history_counts": [],
        "results": [],
    }
    RS_CACHE["storage_mode"] = "NEON_POSTGRES"
    return batches
async def _process_rs_batch(batch_number: int):
    """Process exactly one RS history batch in one HTTP request."""
    global RS_CACHE
    if RS_CACHE.get("requested_symbols", 0) == 0:
        if not _restore_rs_checkpoint():
            return {"status": "EMPTY", "message": "Run /rs-refresh first"}
    total_batches = RS_CACHE.get("total_batches", 0)
    if batch_number < 1 or batch_number > total_batches:
        return {
            "status": "ERROR",
            "message": f"batch must be between 1 and {total_batches}",
        }
    completed = RS_CACHE.get("completed_batches", 0)
    if batch_number <= completed:
        return {
            "status": "ALREADY_DONE",
            "batch": batch_number,
            "completed_batches": completed,
            "total_batches": total_batches,
        }
    if batch_number != completed + 1:
        return {
            "status": "ERROR",
            "message": f"Next batch must be {completed + 1}",
            "completed_batches": completed,
            "requested_batch": batch_number,
        }
    symbols = RS_CACHE.get("symbols", [])
    start = (batch_number - 1) * RS_CACHE["batch_size"]
    end = min(start + RS_CACHE["batch_size"], len(symbols))
    batch = symbols[start:end]
    started = time.perf_counter()
    RS_CACHE["status"] = "RUNNING_BATCH"
    RS_CACHE["current_batch"] = batch_number
    RS_CACHE["last_batch_status"] = "RUNNING"
    try:
        results = await _load_rs_history_batch(
            symbols=batch,
            days=RS_CACHE["days"],
            concurrency=RS_CACHE["concurrency"],
        )
        all_results = list(RS_CACHE.get("results", []))
        all_results.extend(results)
        RS_CACHE["results"] = all_results
        RS_CACHE["processed_symbols"] = len(all_results)
        RS_CACHE["completed_batches"] = batch_number
        RS_CACHE["last_batch_status"] = "OK"
        RS_CACHE["successful_symbols"] = sum(
            1 for item in all_results
            if item.get("status") in ("ELIGIBLE", "INSUFFICIENT_HISTORY")
        )
        RS_CACHE["eligible_symbols"] = sum(
            1 for item in all_results if item.get("status") == "ELIGIBLE"
        )
        RS_CACHE["empty_symbols"] = sum(
            1 for item in all_results if item.get("status") == "EMPTY"
        )
        RS_CACHE["insufficient_history_symbols"] = sum(
            1 for item in all_results
            if item.get("status") == "INSUFFICIENT_HISTORY"
        )
        RS_CACHE["failed_symbols"] = sum(
            1 for item in all_results if item.get("status") == "ERROR"
        )
        RS_CACHE["history_counts"] = [
            item["count"] for item in all_results if item.get("count", 0) > 0
        ]
        RS_CACHE["rows"] = _build_rs_rows(all_results)
        RS_CACHE["by_symbol"] = {
            row["symbol"]: row for row in RS_CACHE["rows"]
        }
        RS_CACHE["status"] = (
            "BATCH_COMPLETE" if batch_number < total_batches else "ALL_BATCHES_COMPLETE"
        )
        RS_CACHE["ranking_status"] = (
            "PARTIAL" if batch_number < total_batches else "READY_TO_FINALIZE"
        )
        RS_CACHE["errors"] = [
            {"symbol": item["symbol"], "error": item.get("error")}
            for item in all_results if item.get("status") == "ERROR"
        ][:50]
        RS_CACHE["checkpoint_saved_at"] = time.time()
        RS_CACHE["storage_mode"] = "NEON_POSTGRES"
        RS_CACHE["checkpoint_persisted"] = False
        RS_CACHE["checkpoint_error"] = "Legacy /rs-batch path is not the Neon batch runner; use /rs-run-all."
        batch_elapsed = round((time.perf_counter() - started) * 1000, 1)
        next_batch = batch_number + 1 if batch_number < total_batches else None
        return {
            "status": RS_CACHE["status"],
            "batch": batch_number,
            "batch_symbols": len(batch),
            "processed_symbols": RS_CACHE["processed_symbols"],
            "requested_symbols": RS_CACHE["requested_symbols"],
            "progress_pct": round(
                RS_CACHE["processed_symbols"] / RS_CACHE["requested_symbols"] * 100, 2
            ),
            "completed_batches": batch_number,
            "total_batches": total_batches,
            "eligible_symbols": RS_CACHE["eligible_symbols"],
            "insufficient_history_symbols": RS_CACHE["insufficient_history_symbols"],
            "empty_symbols": RS_CACHE["empty_symbols"],
            "failed_symbols": RS_CACHE["failed_symbols"],
            "batch_elapsed_ms": batch_elapsed,
            "next_batch": next_batch,
            "next_action": (
                f"Call /rs-batch?batch={next_batch}"
                if next_batch else "Call /rs-finalize"
            ),
        }
    except Exception as exc:
        RS_CACHE["status"] = "ERROR"
        RS_CACHE["last_batch_status"] = "ERROR"
        RS_CACHE["errors"] = [str(exc)]
        return {
            "status": "ERROR",
            "batch": batch_number,
            "error": str(exc),
        }
@app.get("/rs-refresh")
async def rs_refresh(
    days: int = Query(600, ge=400, le=900),
    concurrency: int = Query(8, ge=1, le=12),
    limit: int = Query(100, ge=0, le=2000),
    batch_size: int = Query(50, ge=25, le=100),
):
    """Legacy endpoint disabled; use the Neon-backed browser runner."""
    return {"status": "USE_NEON_RUNNER", "next": "/rs-run-all?limit=1522&days=600&concurrency=4&batch_size=50"}
@app.get("/rs-batch")
async def rs_batch(
    batch: int = Query(1, ge=1, description="Batch number, starting at 1"),
):
    """Legacy endpoint disabled; use the Neon-backed browser runner."""
    return {"status": "USE_NEON_RUNNER", "next": "/rs-run-all?limit=1522&days=600&concurrency=4&batch_size=50"}
@app.get("/rs-finalize")
async def rs_finalize():
    """Legacy endpoint disabled; the Neon browser runner finalizes and persists RS."""
    return {"status": "USE_NEON_RUNNER", "next": "/rs-run-all?limit=1522&days=600&concurrency=4&batch_size=50"}
    global RS_CACHE
    if RS_CACHE.get("requested_symbols", 0) == 0:
        if not _restore_rs_checkpoint():
            return {"status": "EMPTY", "message": "Run /rs-refresh first"}
    if RS_CACHE.get("completed_batches", 0) != RS_CACHE.get("total_batches", 0):
        return {
            "status": "NOT_READY",
            "completed_batches": RS_CACHE.get("completed_batches", 0),
            "total_batches": RS_CACHE.get("total_batches", 0),
            "next_batch": RS_CACHE.get("completed_batches", 0) + 1,
        }
    started = time.perf_counter()
    all_results = RS_CACHE.get("results", [])
    final_rows = _build_rs_rows(all_results)
    RS_CACHE["rows"] = final_rows
    RS_CACHE["by_symbol"] = {row["symbol"]: row for row in final_rows}
    RS_CACHE["eligible_symbols"] = len(final_rows)
    RS_CACHE["ranking_status"] = "FINAL"
    RS_CACHE["status"] = "OK" if RS_CACHE["failed_symbols"] == 0 else "PARTIAL"
    RS_CACHE["finished_at"] = time.time()
    RS_CACHE["elapsed_ms"] = round(
        (time.perf_counter() - started) * 1000, 1
    )
    checkpoint_ok = _save_rs_checkpoint(all_results)
    return {
        "status": RS_CACHE["status"],
        "checkpoint_persisted": bool(checkpoint_ok),
        "checkpoint_saved_at": RS_CACHE.get("checkpoint_saved_at"),
        "checkpoint_error": RS_CACHE.get("checkpoint_error"),
        "storage_mode": RS_CACHE.get("storage_mode", "GITHUB_CHECKPOINT"),
        "ranking_status": "FINAL",
        "requested_symbols": RS_CACHE["requested_symbols"],
        "processed_symbols": RS_CACHE["processed_symbols"],
        "eligible_symbols": RS_CACHE["eligible_symbols"],
        "failed_symbols": RS_CACHE["failed_symbols"],
        "completed_batches": RS_CACHE["completed_batches"],
        "total_batches": RS_CACHE["total_batches"],
        "elapsed_ms": RS_CACHE["elapsed_ms"],
        "next": "Call /rs?top_n=50",
    }
@app.get("/rs-status")
async def rs_status():
    if not RS_CACHE.get("by_symbol"):
        try:
            _load_final_run_into_cache(_db_restore_latest_final())
        except Exception:
            pass
    processed = RS_CACHE.get("processed_symbols", 0)
    requested = RS_CACHE.get("requested_symbols", 0)
    try:
        db = _db_healthcheck()
        db_status = "CONNECTED"
        db_error = None
    except Exception as exc:
        db_status = "ERROR"
        db_error = f"{type(exc).__name__}: {str(exc)[:180]}"
    return {
        "status": RS_CACHE.get("status"),
        "ranking_status": RS_CACHE.get("ranking_status"),
        "requested_symbols": requested,
        "processed_symbols": processed,
        "progress_pct": round(processed / requested * 100, 2) if requested else 0,
        "successful_symbols": RS_CACHE.get("successful_symbols", 0),
        "eligible_symbols": RS_CACHE.get("eligible_symbols", 0),
        "empty_symbols": RS_CACHE.get("empty_symbols", 0),
        "insufficient_history_symbols": RS_CACHE.get("insufficient_history_symbols", 0),
        "failed_symbols": RS_CACHE.get("failed_symbols", 0),
        "days": RS_CACHE.get("days"), "concurrency": RS_CACHE.get("concurrency"),
        "batch_size": RS_CACHE.get("batch_size"),
        "current_batch": RS_CACHE.get("current_batch", 0),
        "completed_batches": RS_CACHE.get("completed_batches", 0),
        "total_batches": RS_CACHE.get("total_batches", 0),
        "last_batch_status": RS_CACHE.get("last_batch_status"),
        "checkpoint_saved_at": RS_CACHE.get("checkpoint_saved_at"),
        "checkpoint_persisted": bool(RS_CACHE.get("checkpoint_persisted", False)),
        "checkpoint_error": RS_CACHE.get("checkpoint_error"),
        "checkpoint_file": "Neon PostgreSQL",
        "storage_mode": "NEON_POSTGRES",
        "database_status": db_status,
        "database_error": db_error,
        "storage_note": "RS batches and final results are stored in Neon PostgreSQL.",
        "minimum_candles": RS_CACHE.get("minimum_candles", 251),
        "formula": RS_CACHE.get("formula"),
        "vnindex_in_formula": False,
        "elapsed_ms": RS_CACHE.get("elapsed_ms"),
        "errors": RS_CACHE.get("errors", [])[:10],
    }
@app.get("/storage-check")
async def storage_check():
    """Safe diagnostic: create tables and verify one database read/write transaction."""
    try:
        result = _db_healthcheck()
        return {"status": "OK", "storage_mode": "NEON_POSTGRES", **result,
                "message": "Neon connection and RS tables are ready. No RS calculation was started."}
    except Exception as exc:
        return {"status": "ERROR", "storage_mode": "NEON_POSTGRES",
                "error": f"{type(exc).__name__}: {str(exc)[:240]}"}
# RS BATCH V5: STATELESS BATCH API
# The browser carries the run manifest/results in localStorage. Each HTTP
# batch request is self-contained and does not depend on server RAM/files.
# ---------------------------------------------------------------------------
class RSBatchRequest(BaseModel):
    run_id: str = Field(min_length=16, max_length=64)
    symbols: list[str] = Field(min_length=1, max_length=100)
    days: int = Field(default=600, ge=400, le=900)
    concurrency: int = Field(default=6, ge=1, le=12)
class RSFinalizeRequest(BaseModel):
    run_id: str = Field(min_length=16, max_length=64)
    symbols: list[str] = Field(min_length=1, max_length=2000)
    results: list[dict] = Field(max_length=2000)
    days: int = Field(default=600, ge=400, le=900)
    concurrency: int = Field(default=6, ge=1, le=12)
    batch_size: int = Field(default=50, ge=25, le=100)
@app.get("/rs-universe")
async def rs_universe(limit: int = Query(1522, ge=1, le=2000), days: int = Query(600, ge=400, le=900), concurrency: int = Query(4, ge=1, le=12), batch_size: int = Query(50, ge=25, le=100)):
    """Create a durable RS run manifest in Neon before any history batch starts."""
    try:
        _db_init()
        universe = await _load_vci_symbols_only()
        if "error" in universe:
            return {"status": "ERROR", "message": universe["error"]}
        symbols = universe.get("symbols", [])[:limit]
        if not symbols:
            return {"status": "EMPTY", "message": "No eligible stock symbols"}
        run_id = _db_create_run(symbols, days, concurrency, batch_size)
        return {"status": "OK", "source": "VCI", "run_id": run_id,
                "requested_symbols": len(symbols), "symbols": symbols,
                "storage_mode": "NEON_POSTGRES"}
    except Exception as exc:
        return {"status": "STORAGE_ERROR", "message": f"Cannot initialize Neon storage: {type(exc).__name__}: {exc}"}
@app.get("/rs-resume")
async def rs_resume():
    """Return the latest incomplete durable RS run, if one exists."""
    try:
        run = _db_get_latest_resumable()
        if not run:
            return {"status": "NO_RESUMABLE_RUN"}
        return {"status": "OK", "run_id": run["run_id"], "symbols": run["symbols"],
                "results": run["results"], "days": run["days"],
                "concurrency": run["concurrency"], "batch_size": run["batch_size"],
                "processed_symbols": run["processed_symbols"], "storage_mode": "NEON_POSTGRES"}
    except Exception as exc:
        return {"status": "STORAGE_ERROR", "message": f"Cannot resume from Neon: {type(exc).__name__}: {exc}"}
@app.get("/rs-run-restore")
async def rs_run_restore(run_id: str = Query(..., min_length=16, max_length=64)):
    """Restore all already-persisted batch results for a specific run."""
    try:
        run = _db_get_run(run_id)
        if not run:
            return {"status": "NOT_FOUND"}
        return {"status": "OK", "run_id": run_id, "symbols": run["symbols"],
                "results": run["results"], "ranking_status": run["ranking_status"],
                "storage_mode": "NEON_POSTGRES"}
    except Exception as exc:
        return {"status": "STORAGE_ERROR", "message": f"Cannot read Neon run: {type(exc).__name__}: {exc}"}
@app.post("/rs-batch-stateless")
async def rs_batch_stateless(payload: RSBatchRequest):
    """Process one batch and durably save its result rows to Neon before replying."""
    try:
        if not _db_run_exists(payload.run_id):
            raise RuntimeError("RS run was not found in Neon; start or resume a run first")
        symbols = list(dict.fromkeys(str(s).strip().upper() for s in payload.symbols if str(s).strip()))
        if not symbols:
            return {"status": "EMPTY", "results": []}
        started = time.perf_counter()
        results = await _load_rs_history_batch(symbols=symbols, days=payload.days, concurrency=payload.concurrency)
        _db_save_batch(payload.run_id, results)
        return {
            "status": "BATCH_COMPLETE", "run_id": payload.run_id,
            "batch_symbols": len(symbols), "processed_symbols": len(results),
            "eligible_symbols": sum(1 for r in results if r.get("status") == "ELIGIBLE"),
            "empty_symbols": sum(1 for r in results if r.get("status") == "EMPTY"),
            "insufficient_history_symbols": sum(1 for r in results if r.get("status") == "INSUFFICIENT_HISTORY"),
            "failed_symbols": sum(1 for r in results if r.get("status") == "ERROR"),
            "database_persisted": True,
            "elapsed_ms": round((time.perf_counter() - started) * 1000, 1),
            "results": results,
        }
    except Exception as exc:
        return {"status": "ERROR", "database_persisted": False,
                "error": f"{type(exc).__name__}: {str(exc)[:240]}"}
@app.post("/rs-finalize-client")
async def rs_finalize_client(payload: RSFinalizeRequest):
    """Accept browser-held batch results and build the final cross-sectional ranking."""
    global RS_CACHE
    symbols = list(dict.fromkeys(
        str(s).strip().upper() for s in payload.symbols if str(s).strip()
    ))
    results_by_symbol = {}
    for item in payload.results:
        if not isinstance(item, dict) or not item.get("symbol"):
            continue
        results_by_symbol[str(item["symbol"]).upper()] = item
    # Keep exactly one result per requested symbol; absent symbols become explicit errors.
    ordered_results = []
    for symbol in symbols:
        item = results_by_symbol.get(symbol)
        if item is None:
            item = {
                "symbol": symbol, "status": "ERROR", "count": 0,
                "score": None, "error": "No result received from browser batch runner"
            }
        ordered_results.append(item)
    # Never publish a FINAL ranking while any requested symbol is still ERROR.
    failed_results = [r for r in ordered_results if r.get("status") == "ERROR"]
    if failed_results:
        RS_CACHE.update({
            "status": "INCOMPLETE",
            "ranking_status": "INCOMPLETE",
            "requested_symbols": len(symbols),
            "processed_symbols": len(ordered_results),
            "failed_symbols": len(failed_results),
            "errors": [
                {"symbol": r.get("symbol"), "error": r.get("error")}
                for r in failed_results
            ][:50],
            "results": ordered_results,
        })
        return {
            "status": "INCOMPLETE",
            "ranking_status": "INCOMPLETE",
            "requested_symbols": len(symbols),
            "processed_symbols": len(ordered_results),
            "failed_symbols": len(failed_results),
            "errors": [
                {"symbol": r.get("symbol"), "error": r.get("error")}
                for r in failed_results
            ][:50],
            "message": "RS ranking withheld: retry ERROR symbols and finalize again.",
        }
    try:
        _db_finalize_run(payload.run_id, symbols, ordered_results, payload.days, payload.concurrency, payload.batch_size)
    except Exception as exc:
        return {"status": "STORAGE_ERROR", "ranking_status": "NOT_FINAL",
                "database_persisted": False,
                "error": f"Neon finalize failed: {type(exc).__name__}: {str(exc)[:240]}"}
    eligible_rows = _build_rs_rows(ordered_results)
    completed = len(symbols)
    total_batches = (completed + payload.batch_size - 1) // payload.batch_size
    RS_CACHE = {
        "status": "OK" if not any(r.get("status") == "ERROR" for r in ordered_results) else "PARTIAL",
        "ranking_status": "FINAL",
        "started_at": None,
        "finished_at": time.time(),
        "elapsed_ms": None,
        "requested_symbols": completed,
        "processed_symbols": completed,
        "successful_symbols": sum(
            1 for r in ordered_results
            if r.get("status") in ("ELIGIBLE", "INSUFFICIENT_HISTORY")
        ),
        "eligible_symbols": len(eligible_rows),
        "empty_symbols": sum(1 for r in ordered_results if r.get("status") == "EMPTY"),
        "insufficient_history_symbols": sum(
            1 for r in ordered_results if r.get("status") == "INSUFFICIENT_HISTORY"
        ),
        "failed_symbols": sum(1 for r in ordered_results if r.get("status") == "ERROR"),
        "days": payload.days,
        "concurrency": payload.concurrency,
        "batch_size": payload.batch_size,
        "current_batch": total_batches,
        "completed_batches": total_batches,
        "total_batches": total_batches,
        "last_batch_status": "OK",
        "checkpoint_saved_at": None,
        "checkpoint_persisted": False,
        "checkpoint_error": None,
        "formula": {"3m": 0.40, "6m": 0.30, "9m": 0.20, "12m": 0.10},
        "minimum_candles": 251,
        "symbols": symbols,
        "rows": eligible_rows,
        "by_symbol": {row["symbol"]: row for row in eligible_rows},
        "errors": [
            {"symbol": r.get("symbol"), "error": r.get("error")}
            for r in ordered_results if r.get("status") == "ERROR"
        ][:50],
        "history_counts": [r.get("count", 0) for r in ordered_results if r.get("count", 0) > 0],
        "results": ordered_results,
    }
    RS_CACHE["storage_mode"] = "NEON_POSTGRES"
    RS_CACHE["checkpoint_persisted"] = True
    RS_CACHE["checkpoint_saved_at"] = time.time()
    RS_CACHE["checkpoint_error"] = None
    return {
        "status": RS_CACHE["status"],
        "database_persisted": True,
        "storage_mode": "NEON_POSTGRES",
        "checkpoint_saved_at": RS_CACHE.get("checkpoint_saved_at"),
        "checkpoint_error": None,
        "ranking_status": "FINAL",
        "requested_symbols": completed,
        "processed_symbols": completed,
        "eligible_symbols": len(eligible_rows),
        "empty_symbols": RS_CACHE["empty_symbols"],
        "insufficient_history_symbols": RS_CACHE["insufficient_history_symbols"],
        "failed_symbols": RS_CACHE["failed_symbols"],
        "completed_batches": total_batches,
        "total_batches": total_batches,
        "formula": {"3m": 0.40, "6m": 0.30, "9m": 0.20, "12m": 0.10},
        "vnindex_in_formula": False,
        "next": "Call /rs?top_n=50",
    }
@app.get("/rs-run-all", response_class=HTMLResponse)
async def rs_run_all_page(
    limit: int = Query(1522, ge=1, le=2000),
    days: int = Query(600, ge=400, le=900),
    concurrency: int = Query(8, ge=1, le=12),
    batch_size: int = Query(50, ge=25, le=100),
):
    """One-link browser runner.
    The browser sequentially calls the existing /rs-batch endpoint.
    No long-running FastAPI background task is used.
    Each batch remains a separate HTTP request, while this page orchestrates
    the sequence in the browser and calls /rs-finalize at the end.
    """
    import html
    params = {
        "limit": limit,
        "days": days,
        "concurrency": concurrency,
        "batch_size": batch_size,
    }
    title = "Investment OS - RS Batch V5 Run All"
    return f"""<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>{html.escape(title)}</title>
<style>
body{{font-family:-apple-system,BlinkMacSystemFont,Segoe UI,Arial,sans-serif;margin:20px;line-height:1.45}}
h2{{margin-bottom:8px}}
#status{{white-space:pre-wrap;font-family:ui-monospace,SFMono-Regular,Menlo,monospace;background:#f5f5f5;padding:14px;border-radius:10px}}
progress{{width:100%;height:24px}}
.small{{color:#666;font-size:14px}}
</style>
</head>
<body>
<h2>Investment OS — RS Batch V6 Neon Auto-Save</h2>
<p class="small">Một link → tuần tự chạy từng batch → Finalize. Không dùng Background Task dài.</p>
<progress id="bar" value="0" max="100"></progress>
<p id="pct">0%</p>
<div id="status">Đang chuẩn bị...</div>
<script>
const CFG = {json.dumps(params)};
const STORE_KEY = "investment_os_rs_batch_v6_neon_" + CFG.limit + "_" + CFG.days + "_" + CFG.batch_size;
const out = document.getElementById("status");
const bar = document.getElementById("bar");
const pct = document.getElementById("pct");
function show(x) {{
  out.textContent = typeof x === "string" ? x : JSON.stringify(x, null, 2);
}}
function updateProgress(done, total) {{
  const p = total ? (done / total * 100) : 0;
  bar.value = p;
  pct.textContent = p.toFixed(1) + "%";
}}
async function getJSON(url) {{
  const r = await fetch(url, {{cache:"no-store"}});
  const t = await r.text();
  let d;
  try {{ d = JSON.parse(t); }} catch(e) {{ throw new Error("HTTP " + r.status + ": " + t.slice(0,400)); }}
  if (!r.ok) throw new Error("HTTP " + r.status + ": " + JSON.stringify(d));
  return d;
}}
async function postJSON(url, body) {{
  const r = await fetch(url, {{
    method:"POST", cache:"no-store",
    headers:{{"Content-Type":"application/json"}},
    body:JSON.stringify(body)
  }});
  const t = await r.text();
  let d;
  try {{ d = JSON.parse(t); }} catch(e) {{ throw new Error("HTTP " + r.status + ": " + t.slice(0,400)); }}
  if (!r.ok) throw new Error("HTTP " + r.status + ": " + JSON.stringify(d));
  return d;
}}
function saveState(s) {{ localStorage.setItem(STORE_KEY, JSON.stringify(s)); }}
function loadState() {{
  try {{ return JSON.parse(localStorage.getItem(STORE_KEY) || "null"); }}
  catch(e) {{ return null; }}
}}
const sleep = ms => new Promise(resolve => setTimeout(resolve, ms));
// Adaptive recovery: if a large request receives HTTP 502, split it into
// smaller requests. This avoids retrying the same failing 50-symbol payload.
async function requestAdaptive(batchSymbols, runId, depth=0) {{
  let lastError = null;
  for (let attempt = 1; attempt <= 2; attempt++) {{
    try {{
      const response = await postJSON("/rs-batch-stateless", {{
        run_id:runId, symbols:batchSymbols, days:CFG.days,
        // Reduce pressure on the data provider when recovering from failures.
        concurrency: depth > 0 ? 2 : CFG.concurrency
      }});
      if (response.status !== "BATCH_COMPLETE" || !Array.isArray(response.results)) {{
        throw new Error(JSON.stringify(response));
      }}
      const returned = new Map(response.results.map(x => [String(x.symbol).toUpperCase(), x]));
      const missingOrFailed = batchSymbols.filter(sym => {{
        const item = returned.get(String(sym).toUpperCase());
        return !item || item.status === "ERROR";
      }});
      const good = batchSymbols
        .map(sym => returned.get(String(sym).toUpperCase()))
        .filter(item => item && item.status !== "ERROR");
      if (missingOrFailed.length === 0) return response.results;
      if (missingOrFailed.length === 1) {{
        const bad = returned.get(String(missingOrFailed[0]).toUpperCase());
        // Retry the one bad symbol through the recursive path below.
        if (batchSymbols.length === 1) {{
          throw new Error((bad && bad.error) || "Single-symbol history request failed");
        }}
      }}
      const recovered = [];
      for (let i = 0; i < missingOrFailed.length; i++) {{
        recovered.push(...await requestAdaptive([missingOrFailed[i]], runId, depth + 1));
      }}
      return good.concat(recovered);
    }} catch(e) {{
      lastError = e;
      if (attempt < 2) await sleep(900 * attempt);
    }}
  }}
  if (batchSymbols.length > 1) {{
    const middle = Math.ceil(batchSymbols.length / 2);
    show(`HTTP 502/lỗi lô ở ${{batchSymbols.length}} mã; tự chia thành ${{middle}} + ${{batchSymbols.length-middle}} mã...`);
    const left = await requestAdaptive(batchSymbols.slice(0, middle), runId, depth + 1);
    const right = await requestAdaptive(batchSymbols.slice(middle), runId, depth + 1);
    return left.concat(right);
  }}
  return [{{
    symbol: String(batchSymbols[0]).toUpperCase(),
    status: "ERROR", count: 0, score: null,
    first_time: null, last_time: null,
    error: lastError ? lastError.message : "Unknown history request failure"
  }}];
}}
async function main() {{
  try {{
    let state = loadState();
    const compatible = state && state.config &&
      state.config.limit === CFG.limit &&
      state.config.days === CFG.days &&
      state.config.batch_size === CFG.batch_size;
    if (!compatible || !Array.isArray(state.symbols) || !Array.isArray(state.results) || !state.run_id) {{
      show("Đang kiểm tra phiên RS đã lưu trên Neon...");
      const resumed = await getJSON("/rs-resume");
      if (resumed.status === "OK" && resumed.days === CFG.days && resumed.batch_size === CFG.batch_size) {{
        state = {{ run_id:resumed.run_id,
          config:{{limit:CFG.limit,days:CFG.days,batch_size:CFG.batch_size,concurrency:CFG.concurrency}},
          symbols:resumed.symbols, results:resumed.results || [], completedBatches:0 }};
        show("Đã tìm thấy phiên RS chưa hoàn thành trên Neon. Đang tiếp tục...");
      }} else {{
        show("Chưa có phiên đang chạy. Đang tạo phiên RS mới...");
        const manifest = await getJSON(`/rs-universe?limit=${{CFG.limit}}&days=${{CFG.days}}&concurrency=${{CFG.concurrency}}&batch_size=${{CFG.batch_size}}`);
        if (manifest.status !== "OK") throw new Error(JSON.stringify(manifest));
        state = {{ run_id:manifest.run_id,
          config:{{limit:CFG.limit,days:CFG.days,batch_size:CFG.batch_size,concurrency:CFG.concurrency}},
          symbols:manifest.symbols, results:[], completedBatches:0 }};
      }}
      saveState(state);
    }} else {{
      const restored = await getJSON(`/rs-run-restore?run_id=${{encodeURIComponent(state.run_id)}}`);
      if (restored.status === "OK") state.results = restored.results || state.results;
      saveState(state);
    }}
    const symbols = state.symbols;
    const total = Math.ceil(symbols.length / CFG.batch_size);
    const bySymbol = new Map((state.results || []).map(x => [String(x.symbol).toUpperCase(), x]));
    // Continue only batches that have not been recorded in browser storage.
    for (let b = 0; b < total; b++) {{
      const batchSymbols = symbols.slice(b * CFG.batch_size, (b + 1) * CFG.batch_size);
      const missing = batchSymbols.filter(s => {{
        const saved = bySymbol.get(String(s).toUpperCase());
        return !saved || saved.status === "ERROR";
      }});
      if (missing.length === 0) {{
        updateProgress(Math.min((b + 1) * CFG.batch_size, symbols.length), symbols.length);
        continue;
      }}
      show(`Đang xử lý batch ${{b+1}}/${{total}} (${{missing.length}} mã cần lấy dữ liệu)...\nKết quả batch đã lưu trên Neon; có thể tiếp tục sau khi Render khởi động lại.`);
      const recoveredResults = await requestAdaptive(missing, state.run_id);
      for (const item of recoveredResults) bySymbol.set(String(item.symbol).toUpperCase(), item);
      const pending = missing.filter(sym => {{
        const saved = bySymbol.get(String(sym).toUpperCase());
        return !saved || saved.status === "ERROR";
      }});
      state.results = Array.from(bySymbol.values());
      state.completedBatches = b;
      saveState(state);
      if (pending.length) {{
        show(`Batch ${{b+1}}/${{total}} đã thử chia nhỏ; còn ${{pending.length}} mã lỗi. Lưu kết quả và tiếp tục các batch khác.`);
      }}
      state.results = Array.from(bySymbol.values());
      state.completedBatches = b + 1;
      saveState(state);
      updateProgress(state.results.filter(x => x.status !== "ERROR").length, symbols.length);
    }}
    // Restore original universe order and ensure one result per requested symbol.
    state.results = symbols.map(s => bySymbol.get(String(s).toUpperCase())).filter(Boolean);
    saveState(state);
    show("Tất cả batch đã có kết quả. Đang tính RS Rating 1–99...");
    const final = await postJSON("/rs-finalize-client", {{
      run_id:state.run_id, symbols, results:state.results, days:CFG.days,
      concurrency:CFG.concurrency, batch_size:CFG.batch_size
    }});
    updateProgress(state.results.filter(x => x.status !== "ERROR").length, symbols.length);
    show(final);
    if (final.ranking_status === "FINAL" && final.database_persisted === true) {{
      out.textContent += "\\n\\nHOÀN TẤT VÀ ĐÃ LƯU NEON POSTGRES. Mở /rs?top_n=50 để xem RS; /leaders có thể khôi phục dữ liệu sau khi Render khởi động lại.";
      state.final = true;
      state.database_persisted = true;
      saveState(state);
    }} else if (final.ranking_status === "FINAL") {{
      out.textContent += "\\n\\nRS ĐÃ TÍNH XONG NHƯNG CHƯA LƯU ĐƯỢC NEON. Không chạy Leaders; gửi lỗi cho ChatGPT.";
      state.final = true;
      state.database_persisted = false;
      saveState(state);
    }}
  }} catch(e) {{
    show("TẠM DỪNG — dữ liệu các batch đã hoàn tất vẫn được lưu trên trình duyệt nếu có.\\nLỗi: " + e.message +
      "\\nMở lại cùng một link để tiếp tục từ những mã chưa có kết quả.");
  }}
}}
main();
</script>
</body>
</html>"""
@app.get("/rs-reset")
async def rs_reset():
    global RS_CACHE
    if RS_CACHE.get("status") in ("RUNNING_BATCH",):
        return {"status": "RUNNING", "message": "Cannot reset while a batch is running"}
    RS_CACHE = {
        "status": "EMPTY", "ranking_status": "NOT_READY", "started_at": None,
        "finished_at": None, "elapsed_ms": None, "requested_symbols": 0,
        "processed_symbols": 0, "successful_symbols": 0, "eligible_symbols": 0,
        "empty_symbols": 0, "insufficient_history_symbols": 0, "failed_symbols": 0,
        "days": 600, "concurrency": 8, "batch_size": 50, "current_batch": 0,
        "completed_batches": 0, "total_batches": 0, "last_batch_status": None,
        "checkpoint_saved_at": None, "checkpoint_persisted": False, "checkpoint_error": None,
        "formula": {"3m": 0.40, "6m": 0.30, "9m": 0.20, "12m": 0.10},
        "minimum_candles": 251, "symbols": [], "rows": [], "by_symbol": {},
        "errors": [], "history_counts": [], "results": [],
    }
    return {"status": "RESET", "engine": "RS Batch V3"}
@app.get("/rs")
async def rs_ranking(
    top_n: int = Query(50, ge=5, le=200, description="Số mã RS cao nhất trả về"),
):
    """Return cached final RS ranking."""
    if not RS_CACHE.get("by_symbol"):
        _restore_rs_checkpoint()
    status = RS_CACHE.get("status")
    if status not in ("OK", "PARTIAL") or RS_CACHE.get("ranking_status") != "FINAL":
        return {
            "status": status,
            "ranking_status": RS_CACHE.get("ranking_status"),
            "message": "RS ranking is not final. Complete all batches and call /rs-finalize.",
            "eligible_symbols": RS_CACHE.get("eligible_symbols", 0),
        }
    return {
        "source": "VCI universe + DNSE history",
        "status": status,
        "ranking_status": "FINAL",
        "version": "RS_BATCH_V6_NEON",
        "formula": {"3m": "40%", "6m": "30%", "9m": "20%", "12m": "10%"},
        "definition": {
            "3m": "% change in price over latest ~63 trading sessions",
            "6m": "% change in price over latest ~126 trading sessions",
            "9m": "% change in price over latest ~189 trading sessions",
            "12m": "% change in price over latest ~250 trading sessions",
        },
        "minimum_candles": 251,
        "vnindex_in_formula": False,
        "requested_symbols": RS_CACHE.get("requested_symbols", 0),
        "successful_symbols": RS_CACHE.get("successful_symbols", 0),
        "eligible_symbols": RS_CACHE.get("eligible_symbols", 0),
        "empty_symbols": RS_CACHE.get("empty_symbols", 0),
        "insufficient_history_symbols": RS_CACHE.get("insufficient_history_symbols", 0),
        "failed_symbols": RS_CACHE.get("failed_symbols", 0),
        "elapsed_ms": RS_CACHE.get("elapsed_ms"),
        "top_rs": RS_CACHE.get("rows", [])[:top_n],
    }
@app.get("/rs-benchmark")
async def rs_benchmark():
    """Validate the two mandatory long-history benchmarks used by the OS."""
    vnindex = await fetch_dnse_ohlcv(
        symbol="VNINDEX", market="index", resolution="1D", days=600
    )
    vcb = await fetch_dnse_ohlcv(
        symbol="VCB", market="stock", resolution="1D", days=600
    )
    vnindex_count = len(vnindex) if isinstance(vnindex, list) else 0
    vcb_count = len(vcb) if isinstance(vcb, list) else 0
    return {
        "source": "DNSE",
        "status": "OK",
        "minimum_required_candles": 251,
        "vnindex": {
            "count": vnindex_count,
            "eligible": vnindex_count >= 251,
            "first_time": vnindex[0].get("time") if vnindex else None,
            "last_time": vnindex[-1].get("time") if vnindex else None,
        },
        "vcb": {
            "count": vcb_count,
            "eligible": vcb_count >= 251,
            "first_time": vcb[0].get("time") if vcb else None,
            "last_time": vcb[-1].get("time") if vcb else None,
        },
        "vnindex_in_stock_rs_formula": False,
    }
@app.get("/rs-history-test")
async def rs_history_test(
    limit: int = Query(
        20,
        ge=5,
        le=100,
        description="Số mã dùng để benchmark lấy lịch sử RS",
    ),
    days: int = Query(
        600,
        ge=300,
        le=900,
        description="Số ngày lịch sử cần lấy; 600 là mặc định để có đủ ~12 tháng giao dịch",
    ),
    concurrency: int = Query(
        8,
        ge=1,
        le=20,
        description="Số request lịch sử chạy đồng thời",
    ),
):
    """Benchmark the bulk historical-data mechanism before full-market RS.
    It uses the VCI universe to select stock symbols, then fetches DNSE daily
    history concurrently. The endpoint intentionally stops at data validation;
    no RS score/ranking is produced here.
    """
    started = time.perf_counter()
    data = await _load_vci_stock_prices()
    if "error" in data:
        return {
            "source": "VCI + DNSE",
            "status": "ERROR",
            "stage": "universe",
            "error": data["error"],
        }
    symbols = data.get("symbols", [])[:limit]
    results = await _load_rs_history_batch(
        symbols=symbols,
        days=days,
        concurrency=concurrency,
    )
    successful = [
        item for item in results
        if item["status"] in ("ELIGIBLE", "INSUFFICIENT_HISTORY")
    ]
    empty = [item for item in results if item["status"] == "EMPTY"]
    errors = [item for item in results if item["status"] == "ERROR"]
    counts = [item["count"] for item in successful]
    elapsed_ms = round((time.perf_counter() - started) * 1000, 1)
    return {
        "source": "VCI + DNSE",
        "status": "OK" if not errors else "PARTIAL",
        "purpose": "RS Batch V3 history benchmark; >250-session eligibility gate",
        "requested_symbols": len(symbols),
        "successful_symbols": len(successful),
        "empty_symbols": len(empty),
        "failed_symbols": len(errors),
        "history_days_requested": days,
        "concurrency": concurrency,
        "min_candles": min(counts) if counts else 0,
        "max_candles": max(counts) if counts else 0,
        "avg_candles": round(sum(counts) / len(counts), 2) if counts else 0,
        "minimum_eligible_candles": 251,
        "symbols_below_251": sum(1 for count in counts if count < 251),
        "symbols_at_least_251": sum(1 for count in counts if count >= 251),
        "elapsed_ms": elapsed_ms,
        "results": results,
    }
@app.on_event("startup")
async def _restore_rs_checkpoint_on_startup():
    """Initialize Neon schema and restore finalized RS if a saved run exists."""
    try:
        _db_init()
        _restore_rs_checkpoint()
    except Exception as exc:
        RS_CACHE["storage_mode"] = "NEON_POSTGRES"
        RS_CACHE["checkpoint_persisted"] = False
        RS_CACHE["checkpoint_error"] = f"Neon startup check failed: {type(exc).__name__}: {str(exc)[:180]}"
    return None
