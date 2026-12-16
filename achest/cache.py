"""Multi-layer cache (RAM LRU + persistent Parquet/SQLite disk) and singleflight."""
from __future__ import annotations

from collections import OrderedDict
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import threading
import time
from typing import Any, Callable

import pandas as pd


class Singleflight:
    """Coalesce concurrent calls for the same key so loader executes only once."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._inflight: dict[Any, _Flight] = {}
        self.coalesced_count = 0

    def do(self, key: Any, loader: Callable[[], Any]) -> Any:
        with self._lock:
            flight = self._inflight.get(key)
            if flight is not None:
                self.coalesced_count += 1
                is_owner = False
            else:
                flight = _Flight()
                self._inflight[key] = flight
                is_owner = True

        if not is_owner:
            flight.event.wait()
            if flight.error is not None:
                raise flight.error
            return flight.result

        try:
            flight.result = loader()
            return flight.result
        except Exception as exc:
            flight.error = exc
            raise
        finally:
            with self._lock:
                self._inflight.pop(key, None)
            flight.event.set()


class _Flight:
    __slots__ = ("event", "result", "error")

    def __init__(self) -> None:
        self.event = threading.Event()
        self.result: Any = None
        self.error: Exception | None = None


def _hash_key(key: Any) -> str:
    raw = json.dumps(key, sort_keys=True, default=str).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()[:32]


class DataCache:
    """Thread-safe L1 (RAM LRU) + L2 (Parquet for frames, SQLite for JSON) cache."""

    def __init__(
        self,
        cache_dir: str | Path | None = None,
        max_ram_frames: int = 512,
        max_ram_json: int = 1024,
    ) -> None:
        base = Path(cache_dir or os.getenv("ACHEST_CACHE_DIR") or Path.home() / ".cache" / "achest")
        self._dir = base
        self._frames_dir = base / "frames"
        self._db_path = base / "extended_cache.db"
        self._disk_enabled = True
        try:
            self._frames_dir.mkdir(parents=True, exist_ok=True)
            self._init_sqlite()
        except Exception:
            self._disk_enabled = False

        self._max_ram_frames = max_ram_frames
        self._max_ram_json = max_ram_json
        self._ram_frames: OrderedDict[str, tuple[float, bool, pd.DataFrame]] = OrderedDict()
        self._ram_json: OrderedDict[str, tuple[float, float, Any]] = OrderedDict()
        self._lock = threading.Lock()
        self._db_lock = threading.Lock()
        self.singleflight = Singleflight()

        self._ram_hits = 0
        self._disk_hits = 0
        self._misses = 0

    def _init_sqlite(self) -> None:
        with sqlite3.connect(self._db_path, timeout=10) as conn:
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS json_cache (
                    k TEXT PRIMARY KEY,
                    expires_at REAL NOT NULL,
                    payload TEXT NOT NULL
                )
                """
            )
            conn.commit()

    # ── DataFrame (OHLCV) cache ──────────────────────────────────────────

    def get_frame(self, key: Any, is_immutable: bool, ttl: float) -> pd.DataFrame | None:
        h = _hash_key(key)
        now = time.monotonic()
        with self._lock:
            entry = self._ram_frames.get(h)
            if entry is not None:
                stored_at, entry_imm, df = entry
                if entry_imm or is_immutable or (now - stored_at) < ttl:
                    self._ram_frames.move_to_end(h)
                    self._ram_hits += 1
                    return df.copy(deep=True)
                del self._ram_frames[h]

        if self._disk_enabled:
            pq_path = self._frames_dir / f"{h}.parquet"
            if pq_path.exists():
                try:
                    if not is_immutable:
                        age = time.time() - pq_path.stat().st_mtime
                        if age >= ttl:
                            raise TimeoutError("expired")
                    df = pd.read_parquet(pq_path)
                    with self._lock:
                        self._ram_frames[h] = (time.monotonic(), is_immutable, df.copy(deep=True))
                        self._ram_frames.move_to_end(h)
                        while len(self._ram_frames) > self._max_ram_frames:
                            self._ram_frames.popitem(last=False)
                        self._disk_hits += 1
                    return df
                except Exception:
                    pass

        with self._lock:
            self._misses += 1
        return None

    def set_frame(self, key: Any, frame: pd.DataFrame, is_immutable: bool) -> None:
        h = _hash_key(key)
        with self._lock:
            self._ram_frames[h] = (time.monotonic(), is_immutable, frame.copy(deep=True))
            self._ram_frames.move_to_end(h)
            while len(self._ram_frames) > self._max_ram_frames:
                self._ram_frames.popitem(last=False)

        if self._disk_enabled and not frame.empty:
            pq_path = self._frames_dir / f"{h}.parquet"
            tmp_path = self._frames_dir / f"{h}.{os.getpid()}.{threading.get_ident()}.tmp"
            try:
                frame.to_parquet(tmp_path)
                os.replace(tmp_path, pq_path)
            except Exception:
                try:
                    if tmp_path.exists():
                        tmp_path.unlink()
                except Exception:
                    pass

    # ── JSON (Eulerpool / extended) cache ────────────────────────────────

    def get_json(self, key: Any, ttl: float) -> tuple[bool, Any]:
        h = _hash_key(key)
        now_mono = time.monotonic()
        with self._lock:
            entry = self._ram_json.get(h)
            if entry is not None:
                stored_at, entry_ttl, payload = entry
                if (now_mono - stored_at) < min(entry_ttl, ttl):
                    self._ram_json.move_to_end(h)
                    self._ram_hits += 1
                    return True, payload
                del self._ram_json[h]

        if self._disk_enabled:
            now_wall = time.time()
            try:
                with self._db_lock, sqlite3.connect(self._db_path, timeout=5) as conn:
                    row = conn.execute(
                        "SELECT expires_at, payload FROM json_cache WHERE k = ?", (h,)
                    ).fetchone()
                    if row is not None:
                        expires_at, raw_payload = row
                        if expires_at > now_wall:
                            payload = json.loads(raw_payload)
                            rem_ttl = expires_at - now_wall
                            with self._lock:
                                self._ram_json[h] = (time.monotonic(), rem_ttl, payload)
                                self._ram_json.move_to_end(h)
                                while len(self._ram_json) > self._max_ram_json:
                                    self._ram_json.popitem(last=False)
                                self._disk_hits += 1
                            return True, payload
                        conn.execute("DELETE FROM json_cache WHERE k = ?", (h,))
                        conn.commit()
            except Exception:
                pass

        with self._lock:
            self._misses += 1
        return False, None

    def set_json(self, key: Any, payload: Any, ttl: float) -> None:
        h = _hash_key(key)
        with self._lock:
            self._ram_json[h] = (time.monotonic(), ttl, payload)
            self._ram_json.move_to_end(h)
            while len(self._ram_json) > self._max_ram_json:
                self._ram_json.popitem(last=False)

        if self._disk_enabled and ttl > 0:
            try:
                raw = json.dumps(payload, default=str)
                expires_at = time.time() + ttl
                with self._db_lock, sqlite3.connect(self._db_path, timeout=5) as conn:
                    conn.execute(
                        "INSERT OR REPLACE INTO json_cache (k, expires_at, payload) VALUES (?, ?, ?)",
                        (h, expires_at, raw),
                    )
                    conn.commit()
            except Exception:
                pass

    def stats(self) -> dict[str, Any]:
        with self._lock:
            ram_frames = len(self._ram_frames)
            ram_json = len(self._ram_json)
            ram_hits = self._ram_hits
            disk_hits = self._disk_hits
            misses = self._misses
        disk_files = 0
        if self._disk_enabled and self._frames_dir.exists():
            try:
                disk_files = sum(1 for _ in self._frames_dir.glob("*.parquet"))
            except Exception:
                pass
        return {
            "ram_hits": ram_hits,
            "disk_hits": disk_hits,
            "misses": misses,
            "coalesced": self.singleflight.coalesced_count,
            "ram_frame_entries": ram_frames,
            "ram_json_entries": ram_json,
            "disk_parquet_files": disk_files,
            "disk_enabled": self._disk_enabled,
        }


_CACHE: DataCache | None = None
_CACHE_LOCK = threading.Lock()


def get_cache() -> DataCache:
    global _CACHE
    if _CACHE is None:
        with _CACHE_LOCK:
            if _CACHE is None:
                _CACHE = DataCache()
    return _CACHE
