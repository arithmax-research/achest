"""Bridge between achest data and kdb+/q: cached in-process fetch + native q IPC tables.

``frame_to_qipc`` serializes a pandas OHLCV frame straight into the kdb+ IPC
wire format for a table (type 98), so q receives a real table with no text
literal to build or ``value``-parse.
"""
from __future__ import annotations

from collections import OrderedDict
from datetime import date
import struct
import threading
import time
from typing import Iterable

import numpy as np
import pandas as pd

from .cache import get_cache
from .hot_universe import is_hot
from .service import DataRequest, fetch

# nanoseconds between 1970-01-01 (pandas epoch) and 2000-01-01 (q epoch)
_Q_EPOCH_NS = 946_684_800 * 1_000_000_000

_COLUMNS = ("timestamp", "symbol", "provider", "open", "high", "low", "close", "volume")


def normalize_symbols(raw) -> list[str]:
    """Accept a symbol atom/list/string (incl. ``"AAPL,MSFT"``) and return a clean list."""
    if raw is None:
        return []
    if isinstance(raw, str):
        items: Iterable = raw.split(",")
    else:
        items = []
        for item in raw:
            items.extend(str(item).split(","))
    return [s.strip() for s in items if s and s.strip()]


def cached_frame(
    symbols: list[str],
    start: date,
    end: date,
    resolution: str = "daily",
    provider: str = "auto",
    data_ttl: float = 60.0,
    hot_ttl: float = 30.0,
) -> pd.DataFrame:
    """In-process equivalent of ``POST /v1/data`` (same cache keys, no HTTP hop)."""
    cache = get_cache()
    key = ("v1/data", tuple(symbols), start.isoformat(), end.isoformat(), resolution, provider)
    immutable = end < date.today()
    ttl = hot_ttl if is_hot(symbols) else data_ttl
    hit = cache.get_frame(key, is_immutable=immutable, ttl=ttl)
    if hit is not None:
        return hit

    def _load() -> pd.DataFrame:
        again = cache.get_frame(key, is_immutable=immutable, ttl=ttl)
        if again is not None:
            return again
        df = fetch(DataRequest(symbols, start, end, resolution, provider))
        cache.set_frame(key, df, is_immutable=immutable)
        return df

    return cache.singleflight.do(key, _load)


# ── q IPC serialization ───────────────────────────────────────────────────

def _vec(type_code: int, count: int, body: bytes, endian: str) -> bytes:
    return bytes([type_code, 0]) + struct.pack(endian + "i", count) + body


def _sym_vec(values: Iterable[str], endian: str) -> bytes:
    vals = [str(v) for v in values]
    body = b"".join(v.encode("utf-8") + b"\x00" for v in vals)
    return _vec(11, len(vals), body, endian)


def _float_vec(arr: np.ndarray, endian: str) -> bytes:
    a = np.asarray(arr, dtype=np.float64).astype(endian + "f8")
    return _vec(9, len(a), a.tobytes(), endian)


def _timestamp_vec(index: pd.DatetimeIndex, endian: str) -> bytes:
    idx = pd.DatetimeIndex(index)
    if idx.tz is not None:
        idx = idx.tz_convert("UTC").tz_localize(None)
    ns = idx.values.astype("datetime64[ns]").astype("int64") - _Q_EPOCH_NS
    a = ns.astype(endian + "i8")
    return _vec(12, len(a), a.tobytes(), endian)


def frame_to_qipc(frame: pd.DataFrame, endian: str = "<") -> bytes:
    """Serialize an achest OHLCV frame as the payload of a q table (type 98)."""
    if frame.index.name == "timestamp" or isinstance(frame.index, pd.DatetimeIndex):
        ts = frame.index
        cols = frame
    else:
        ts = pd.DatetimeIndex(frame["timestamp"])
        cols = frame

    n = len(cols)

    def col(name: str, default):
        return cols[name].to_numpy() if name in cols.columns else np.full(n, default)

    columns = [
        _timestamp_vec(ts, endian),
        _sym_vec(col("symbol", ""), endian),
        _sym_vec(col("provider", ""), endian),
        _float_vec(col("open", np.nan), endian),
        _float_vec(col("high", np.nan), endian),
        _float_vec(col("low", np.nan), endian),
        _float_vec(col("close", np.nan), endian),
        _float_vec(col("volume", 0.0), endian),
    ]
    keys = _sym_vec(_COLUMNS, endian)
    values = bytes([0, 0]) + struct.pack(endian + "i", len(columns)) + b"".join(columns)
    # table = 98, attr 0, then a dict (99) of column names -> column vectors
    return bytes([98, 0, 99]) + keys + values


def qipc_message(payload: bytes, endian: str = "<") -> bytes:
    """Wrap a serialized q object in a sync-response (type 2) IPC header."""
    e = 1 if endian == "<" else 0
    return bytes([e, 2, 0, 0]) + struct.pack(endian + "i", 8 + len(payload)) + payload


# ── serialized-payload cache ──────────────────────────────────────────────
# A repeat query should cost one dict lookup + one socket write, not a frame
# copy and a re-serialization. Bytes are cached per (request, endianness).

_PAYLOADS: "OrderedDict[tuple, tuple[float, bool, bytes]]" = OrderedDict()
_PAYLOADS_LOCK = threading.Lock()
_PAYLOADS_MAX = 512


def cached_payload(key: tuple, immutable: bool, ttl: float, build) -> bytes:
    """Return cached serialized bytes for *key*, calling ``build()`` on a miss."""
    now = time.monotonic()
    with _PAYLOADS_LOCK:
        entry = _PAYLOADS.get(key)
        if entry is not None and (entry[1] or now - entry[0] < ttl):
            _PAYLOADS.move_to_end(key)
            return entry[2]
    payload = build()
    with _PAYLOADS_LOCK:
        _PAYLOADS[key] = (time.monotonic(), immutable, payload)
        _PAYLOADS.move_to_end(key)
        while len(_PAYLOADS) > _PAYLOADS_MAX:
            _PAYLOADS.popitem(last=False)
    return payload
