"""Additional market-data & fundamentals providers with HTTP connection pooling.

Covers:
- Twelve Data (TWELVE_DATA_API)
- Marketstack (MARKET_STACK_API)
- EOD Historical Data / EODHD (EOD_HISTORICAL_DATA_API)
- API Ninjas (API_NINJAS_API)
- SimFin (SIM_FIN_API)
- Business Quant (BUSINESS_QUANT)
"""
from __future__ import annotations

from datetime import datetime, timezone
import os
from typing import Any

import pandas as pd
import requests
from requests.adapters import HTTPAdapter


def _build_pooled_session() -> requests.Session:
    session = requests.Session()
    adapter = HTTPAdapter(pool_connections=20, pool_maxsize=20, max_retries=0)
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    session.headers.update({"User-Agent": "achest/0.5.0"})
    return session


_SESSION = _build_pooled_session()
_TIMEOUT = 15


def _empty_ohlcv() -> pd.DataFrame:
    return pd.DataFrame(columns=["open", "high", "low", "close", "volume"])


def _normalize_bars(bars: list[dict[str, Any]]) -> pd.DataFrame:
    if not bars:
        return _empty_ohlcv()
    frame = pd.DataFrame(bars)
    frame["timestamp"] = pd.to_datetime(frame["timestamp"], utc=True)
    for col in ("open", "high", "low", "close", "volume"):
        frame[col] = pd.to_numeric(frame[col], errors="coerce")
    frame = frame.dropna(subset=["timestamp", "close"])
    if frame.empty:
        return _empty_ohlcv()
    frame["volume"] = frame["volume"].fillna(0.0)
    return frame.set_index("timestamp").sort_index()[["open", "high", "low", "close", "volume"]]


# ── Twelve Data ──────────────────────────────────────────────────────────

_TWELVE_INTERVALS = {
    "minute": "1min",
    "hour": "1h",
    "daily": "1day",
    "weekly": "1week",
    "monthly": "1month",
}


def _twelve_symbol(symbol: str) -> str:
    clean = symbol.upper().strip()
    if clean.endswith("USDT"):
        return f"{clean[:-4]}/USD"
    if clean.endswith("USDC"):
        return f"{clean[:-4]}/USD"
    if clean.endswith("-USD"):
        return f"{clean[:-4]}/USD"
    if len(clean) == 6 and clean.isalpha() and clean[:3] in {"EUR", "GBP", "USD", "JPY", "CHF", "AUD", "NZD", "CAD"}:
        return f"{clean[:3]}/{clean[3:]}"
    if clean.endswith("=X"):
        base = clean[:-2]
        if len(base) == 6:
            return f"{base[:3]}/{base[3:]}"
    return clean


def _clean_env(name: str) -> str:
    return os.getenv(name, "").strip().strip("\"'")


def fetch_twelve_data(symbol: str, request: Any) -> pd.DataFrame:
    api_key = _clean_env("TWELVE_DATA_API")
    if not api_key:
        raise RuntimeError("TWELVE_DATA_API is not configured")
    interval = _TWELVE_INTERVALS.get(request.resolution)
    if not interval:
        raise ValueError(f"Twelve Data does not support {request.resolution}")

    params = {
        "symbol": _twelve_symbol(symbol),
        "interval": interval,
        "start_date": request.start.isoformat(),
        "end_date": f"{request.end.isoformat()} 23:59:59",
        "apikey": api_key,
        "outputsize": 5000,
        "order": "ASC",
    }
    resp = _SESSION.get("https://api.twelvedata.com/time_series", params=params, timeout=_TIMEOUT)
    resp.raise_for_status()
    payload = resp.json()
    if payload.get("status") == "error":
        code = payload.get("code", "")
        msg = payload.get("message", "unknown error")
        if str(code) == "429" or "limit" in msg.lower():
            raise RuntimeError(f"429 Twelve Data rate limit: {msg}")
        raise RuntimeError(f"Twelve Data error ({code}): {msg}")

    values = payload.get("values") or []
    bars = [
        {
            "timestamp": row["datetime"],
            "open": row.get("open", row.get("close")),
            "high": row.get("high", row.get("close")),
            "low": row.get("low", row.get("close")),
            "close": row["close"],
            "volume": row.get("volume", 0.0),
        }
        for row in values
    ]
    return _normalize_bars(bars)


# ── Marketstack ──────────────────────────────────────────────────────────

def fetch_marketstack(symbol: str, request: Any) -> pd.DataFrame:
    api_key = _clean_env("MARKET_STACK_API")
    if not api_key:
        raise RuntimeError("MARKET_STACK_API is not configured")
    if request.resolution not in {"daily", "hour", "minute"}:
        raise ValueError(f"Marketstack does not support {request.resolution}")

    endpoint = "eod" if request.resolution == "daily" else "intraday"
    params = {
        "access_key": api_key,
        "symbols": symbol.upper().strip(),
        "date_from": request.start.isoformat(),
        "date_to": request.end.isoformat(),
        "limit": 1000,
    }
    if endpoint == "intraday":
        params["interval"] = "1hour" if request.resolution == "hour" else "1min"

    # Try HTTPS first; fall back to HTTP for free-tier plans that disallow HTTPS
    url = f"https://api.marketstack.com/v1/{endpoint}"
    resp = _SESSION.get(url, params=params, timeout=_TIMEOUT)
    if resp.status_code in (403, 422) and "https" in resp.text.lower():
        resp = _SESSION.get(f"http://api.marketstack.com/v1/{endpoint}", params=params, timeout=_TIMEOUT)
    if resp.status_code == 429:
        raise RuntimeError(f"429 Marketstack rate limit: {resp.text[:200]}")
    resp.raise_for_status()
    payload = resp.json()
    if "error" in payload:
        err = payload["error"]
        msg = err.get("message", str(err)) if isinstance(err, dict) else str(err)
        if "rate" in msg.lower() or "usage" in msg.lower():
            raise RuntimeError(f"429 Marketstack limit: {msg}")
        raise RuntimeError(f"Marketstack error: {msg}")

    rows = payload.get("data") or []
    bars = [
        {
            "timestamp": row["date"],
            "open": row.get("open", row.get("close")),
            "high": row.get("high", row.get("close")),
            "low": row.get("low", row.get("close")),
            "close": row["close"],
            "volume": row.get("volume", 0.0),
        }
        for row in rows
        if row.get("close") is not None
    ]
    return _normalize_bars(bars)


# ── EOD Historical Data (EODHD) ──────────────────────────────────────────

def _eodhd_symbol(symbol: str) -> str:
    clean = symbol.upper().strip()
    if clean.endswith("USDT"):
        return f"{clean[:-4]}-USD.CC"
    if clean.endswith("USDC"):
        return f"{clean[:-4]}-USD.CC"
    if clean.endswith("-USD"):
        return f"{clean}.CC"
    if clean.startswith("^"):
        return f"{clean[1:]}.INDX"
    if len(clean) == 6 and clean.isalpha() and clean[:3] in {"EUR", "GBP", "USD", "JPY", "CHF", "AUD", "NZD", "CAD"}:
        return f"{clean}.FOREX"
    if "." not in clean:
        return f"{clean}.US"
    return clean


def fetch_eodhd(symbol: str, request: Any) -> pd.DataFrame:
    api_key = _clean_env("EOD_HISTORICAL_DATA_API")
    if not api_key:
        raise RuntimeError("EOD_HISTORICAL_DATA_API is not configured")
    period_map = {"daily": "d", "weekly": "w", "monthly": "m"}
    period = period_map.get(request.resolution)
    if not period:
        raise ValueError(f"EODHD EOD endpoint does not support {request.resolution}")

    eod_sym = _eodhd_symbol(symbol)
    params = {
        "api_token": api_key,
        "fmt": "json",
        "from": request.start.isoformat(),
        "to": request.end.isoformat(),
        "period": period,
    }
    resp = _SESSION.get(f"https://eodhd.com/api/eod/{eod_sym}", params=params, timeout=_TIMEOUT)
    if resp.status_code == 429:
        raise RuntimeError(f"429 EODHD rate limit: {resp.text[:200]}")
    resp.raise_for_status()
    rows = resp.json()
    if not isinstance(rows, list):
        raise RuntimeError(f"EODHD unexpected response: {str(rows)[:200]}")

    bars = [
        {
            "timestamp": row["date"],
            "open": row.get("open", row.get("close")),
            "high": row.get("high", row.get("close")),
            "low": row.get("low", row.get("close")),
            "close": row["close"],
            "volume": row.get("volume", 0.0),
        }
        for row in rows
        if row.get("close") is not None
    ]
    return _normalize_bars(bars)


def fetch_eodhd_fundamentals(ticker: str, data_type: str = "overview") -> dict | list | None:
    api_key = _clean_env("EOD_HISTORICAL_DATA_API")
    if not api_key:
        return None
    sym = _eodhd_symbol(ticker)
    filter_map = {
        "overview": "General",
        "profile": "General",
        "income": "Financials::Income_Statement::yearly",
        "balance": "Financials::Balance_Sheet::yearly",
        "cashflow": "Financials::Cash_Flow::yearly",
    }
    flt = filter_map.get(data_type)
    if not flt:
        return None
    resp = _SESSION.get(
        f"https://eodhd.com/api/fundamentals/{sym}",
        params={"api_token": api_key, "fmt": "json", "filter": flt},
        timeout=_TIMEOUT,
    )
    if resp.status_code != 200:
        return None
    return resp.json()


# ── API Ninjas ───────────────────────────────────────────────────────────

def fetch_api_ninjas(symbol: str, request: Any) -> pd.DataFrame:
    api_key = _clean_env("API_NINJAS_API")
    if not api_key:
        raise RuntimeError("API_NINJAS_API is not configured")

    headers = {"X-Api-Key": api_key}
    clean = symbol.upper().strip()

    # Forex pair
    if "/" in clean or (len(clean) == 6 and clean[:3] in {"EUR", "GBP", "USD", "JPY", "CHF", "AUD", "NZD", "CAD"}):
        pair = clean.replace("/", "_").replace("-", "_")
        if "_" not in pair and len(pair) == 6:
            pair = f"{pair[:3]}_{pair[3:]}"
        resp = _SESSION.get("https://api.api-ninjas.com/v1/exchangerate", params={"pair": pair}, headers=headers, timeout=_TIMEOUT)
        if resp.status_code == 429:
            raise RuntimeError("429 API Ninjas rate limit")
        resp.raise_for_status()
        data = resp.json()
        price = data.get("exchange_rate")
        if price is None:
            return _empty_ohlcv()
        ts = datetime.now(timezone.utc)
        return _normalize_bars([{"timestamp": ts, "open": price, "high": price, "low": price, "close": price, "volume": 0.0}])

    # Stock price snapshot
    resp = _SESSION.get("https://api.api-ninjas.com/v1/stockprice", params={"ticker": clean}, headers=headers, timeout=_TIMEOUT)
    if resp.status_code == 429:
        raise RuntimeError("429 API Ninjas rate limit")
    resp.raise_for_status()
    data = resp.json()
    price = data.get("price") if isinstance(data, dict) else None
    if price is None:
        return _empty_ohlcv()
    ts_raw = data.get("updated")
    ts = datetime.fromtimestamp(int(ts_raw), tz=timezone.utc) if ts_raw else datetime.now(timezone.utc)
    return _normalize_bars([{"timestamp": ts, "open": price, "high": price, "low": price, "close": price, "volume": 0.0}])


# ── SimFin ───────────────────────────────────────────────────────────────

def fetch_simfin(symbol: str, request: Any) -> pd.DataFrame:
    api_key = _clean_env("SIM_FIN_API")
    if not api_key:
        raise RuntimeError("SIM_FIN_API is not configured")
    if request.resolution != "daily":
        raise ValueError(f"SimFin only supports daily prices, not {request.resolution}")

    headers = {"Authorization": f"api-key {api_key}"}
    params = {
        "ticker": symbol.upper().strip(),
        "start": request.start.isoformat(),
        "end": request.end.isoformat(),
    }
    resp = _SESSION.get(
        "https://backend.simfin.com/api/v3/companies/prices/compact",
        params=params,
        headers=headers,
        timeout=_TIMEOUT,
    )
    if resp.status_code == 429:
        raise RuntimeError("429 SimFin rate limit")
    resp.raise_for_status()
    payload = resp.json()
    if not isinstance(payload, list) or not payload:
        return _empty_ohlcv()

    entry = payload[0]
    cols = entry.get("columns") or []
    rows = entry.get("data") or []
    if not cols or not rows:
        return _empty_ohlcv()

    idx = {c.lower(): i for i, c in enumerate(cols)}
    date_i = idx.get("date")
    close_i = idx.get("last closing price") if "last closing price" in idx else idx.get("close")
    open_i = idx.get("opening price") if "opening price" in idx else idx.get("open", close_i)
    high_i = idx.get("highest price") if "highest price" in idx else idx.get("high", close_i)
    low_i = idx.get("lowest price") if "lowest price" in idx else idx.get("low", close_i)
    vol_i = idx.get("trading volume") if "trading volume" in idx else idx.get("volume")

    if date_i is None or close_i is None:
        return _empty_ohlcv()

    bars = [
        {
            "timestamp": r[date_i],
            "open": r[open_i] if open_i is not None and r[open_i] is not None else r[close_i],
            "high": r[high_i] if high_i is not None and r[high_i] is not None else r[close_i],
            "low": r[low_i] if low_i is not None and r[low_i] is not None else r[close_i],
            "close": r[close_i],
            "volume": r[vol_i] if vol_i is not None and r[vol_i] is not None else 0.0,
        }
        for r in rows
        if r[close_i] is not None
    ]
    return _normalize_bars(bars)


def fetch_simfin_fundamentals(ticker: str, data_type: str = "overview") -> dict | list | None:
    api_key = _clean_env("SIM_FIN_API")
    if not api_key:
        return None
    headers = {"Authorization": f"api-key {api_key}"}
    clean = ticker.upper().strip()

    if data_type in ("overview", "profile"):
        resp = _SESSION.get(
            "https://backend.simfin.com/api/v3/companies/general/compact",
            params={"ticker": clean},
            headers=headers,
            timeout=_TIMEOUT,
        )
        if resp.status_code != 200:
            return None
        payload = resp.json()
        if isinstance(payload, dict) and payload.get("columns") and payload.get("data"):
            cols = payload["columns"]
            return dict(zip(cols, payload["data"][0]))
        return None

    stmt_map = {"income": "pl", "balance": "bs", "cashflow": "cf"}
    stmt = stmt_map.get(data_type)
    if not stmt:
        return None
    resp = _SESSION.get(
        "https://backend.simfin.com/api/v3/companies/statements/compact",
        params={"ticker": clean, "statements": stmt, "period": "fy"},
        headers=headers,
        timeout=_TIMEOUT,
    )
    if resp.status_code != 200:
        return None
    payload = resp.json()
    if isinstance(payload, list) and payload:
        stmts = payload[0].get("statements") or []
        if stmts:
            cols = stmts[0].get("columns") or []
            rows = stmts[0].get("data") or []
            return [dict(zip(cols, r)) for r in rows]
    return None


# ── Business Quant ───────────────────────────────────────────────────────

def fetch_business_quant(symbol: str, request: Any) -> pd.DataFrame:
    """Business Quant is primarily a fundamentals/KPIs provider; OHLCV returns empty gracefully."""
    api_key = _clean_env("BUSINESS_QUANT")
    if not api_key:
        raise RuntimeError("BUSINESS_QUANT is not configured")
    return _empty_ohlcv()


def fetch_business_quant_fundamentals(ticker: str) -> dict | list | None:
    api_key = _clean_env("BUSINESS_QUANT")
    if not api_key:
        return None
    resp = _SESSION.get(
        "https://api.businessquant.com/v1/fundamentals",
        params={"ticker": ticker.upper().strip(), "api_key": api_key},
        timeout=_TIMEOUT,
    )
    if resp.status_code != 200:
        return None
    return resp.json()


# ── Finnhub ──────────────────────────────────────────────────────────────

_FINNHUB_RES = {
    "minute": "1",
    "hour": "60",
    "daily": "D",
    "weekly": "W",
    "monthly": "M",
}


def _finnhub_key() -> str:
    return _clean_env("FINNHUB_API_KEY") or _clean_env("FINNHUB")


def fetch_finnhub(symbol: str, request: Any) -> pd.DataFrame:
    api_key = _finnhub_key()
    if not api_key:
        raise RuntimeError("FINNHUB_API_KEY is not configured")
    res = _FINNHUB_RES.get(request.resolution)
    if not res:
        raise ValueError(f"Finnhub does not support {request.resolution}")

    clean = symbol.upper().strip()
    start_ts = int(datetime(request.start.year, request.start.month, request.start.day, tzinfo=timezone.utc).timestamp())
    end_ts = int(datetime(request.end.year, request.end.month, request.end.day, 23, 59, 59, tzinfo=timezone.utc).timestamp())

    if clean.endswith(("USDT", "USDC")):
        endpoint = "https://finnhub.io/api/v1/crypto/candle"
        fh_sym = f"BINANCE:{clean}"
    elif clean.endswith("-USD"):
        endpoint = "https://finnhub.io/api/v1/crypto/candle"
        fh_sym = f"BINANCE:{clean[:-4]}USDT"
    elif "/" in clean or (len(clean) == 6 and clean.isalpha() and clean[:3] in {"EUR", "GBP", "USD", "JPY", "CHF", "AUD", "NZD", "CAD"}):
        endpoint = "https://finnhub.io/api/v1/forex/candle"
        pair = clean.replace("/", "_").replace("-", "_")
        if "_" not in pair and len(pair) == 6:
            pair = f"{pair[:3]}_{pair[3:]}"
        fh_sym = f"OANDA:{pair}"
    else:
        endpoint = "https://finnhub.io/api/v1/stock/candle"
        fh_sym = clean

    resp = _SESSION.get(
        endpoint,
        params={"symbol": fh_sym, "resolution": res, "from": start_ts, "to": end_ts, "token": api_key},
        timeout=_TIMEOUT,
    )
    if resp.status_code == 429:
        raise RuntimeError("429 Finnhub rate limit")
    if resp.status_code == 403 and endpoint.endswith("/stock/candle"):
        # Free tier restricts /stock/candle; fall back to /quote for current bar
        q = _SESSION.get("https://finnhub.io/api/v1/quote", params={"symbol": fh_sym, "token": api_key}, timeout=_TIMEOUT)
        if q.status_code == 429:
            raise RuntimeError("429 Finnhub rate limit")
        q.raise_for_status()
        qd = q.json()
        if qd.get("c") and qd.get("t"):
            ts = datetime.fromtimestamp(int(qd["t"]), tz=timezone.utc)
            return _normalize_bars([{
                "timestamp": ts,
                "open": qd.get("o", qd["c"]),
                "high": qd.get("h", qd["c"]),
                "low": qd.get("l", qd["c"]),
                "close": qd["c"],
                "volume": 0.0,
            }])
        return _empty_ohlcv()

    resp.raise_for_status()
    data = resp.json()
    if data.get("s") != "ok":
        return _empty_ohlcv()

    ts_list = data.get("t") or []
    o_list = data.get("o") or []
    h_list = data.get("h") or []
    l_list = data.get("l") or []
    c_list = data.get("c") or []
    v_list = data.get("v") or [0.0] * len(ts_list)
    bars = [
        {
            "timestamp": datetime.fromtimestamp(int(t), tz=timezone.utc),
            "open": o_list[i],
            "high": h_list[i],
            "low": l_list[i],
            "close": c_list[i],
            "volume": v_list[i] if i < len(v_list) else 0.0,
        }
        for i, t in enumerate(ts_list)
    ]
    return _normalize_bars(bars)


def fetch_finnhub_fundamentals(ticker: str, data_type: str = "overview") -> dict | list | None:
    api_key = _finnhub_key()
    if not api_key:
        return None
    clean = ticker.upper().strip()
    if data_type in ("overview", "profile"):
        resp = _SESSION.get(
            "https://finnhub.io/api/v1/stock/profile2",
            params={"symbol": clean, "token": api_key},
            timeout=_TIMEOUT,
        )
        if resp.status_code == 200 and resp.json():
            return resp.json()
    if data_type == "metrics":
        resp = _SESSION.get(
            "https://finnhub.io/api/v1/stock/metric",
            params={"symbol": clean, "metric": "all", "token": api_key},
            timeout=_TIMEOUT,
        )
        if resp.status_code == 200 and resp.json():
            return resp.json()
    return None
