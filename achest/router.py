"""Cost-aware load balancer, sliding-window rate limiter, and circuit breaker."""
from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field
import threading
import time
from typing import Callable


@dataclass(frozen=True)
class ProviderConfig:
    name: str
    cost_tier: int  # 0=free/unlimited, 1=free/cheap quota, 2=premium/scarce
    rpm_limit: int  # soft requests-per-minute cap for load distribution


DEFAULT_PROVIDER_CONFIGS: dict[str, ProviderConfig] = {
    # Tier 0: Free / generous public or unlimited
    "yahoo": ProviderConfig("yahoo", cost_tier=0, rpm_limit=60),
    "binance": ProviderConfig("binance", cost_tier=0, rpm_limit=120),
    "fred": ProviderConfig("fred", cost_tier=0, rpm_limit=60),
    # Tier 1: Free/low-cost API tiers — distribute load across these
    "twelve_data": ProviderConfig("twelve_data", cost_tier=1, rpm_limit=8),
    "marketstack": ProviderConfig("marketstack", cost_tier=1, rpm_limit=10),
    "eodhd": ProviderConfig("eodhd", cost_tier=1, rpm_limit=20),
    "api_ninjas": ProviderConfig("api_ninjas", cost_tier=1, rpm_limit=30),
    "simfin": ProviderConfig("simfin", cost_tier=1, rpm_limit=20),
    "business_quant": ProviderConfig("business_quant", cost_tier=1, rpm_limit=20),
    "finnhub": ProviderConfig("finnhub", cost_tier=1, rpm_limit=55),
    "alpaca": ProviderConfig("alpaca", cost_tier=1, rpm_limit=60),
    "tiingo": ProviderConfig("tiingo", cost_tier=1, rpm_limit=50),
    "alpha_vantage": ProviderConfig("alpha_vantage", cost_tier=1, rpm_limit=5),
    "quandl": ProviderConfig("quandl", cost_tier=1, rpm_limit=20),
    # Tier 2: Premium / scarce quotas — preserve for when cheaper tiers can't serve
    "eulerpool": ProviderConfig("eulerpool", cost_tier=2, rpm_limit=30),
    "databento": ProviderConfig("databento", cost_tier=2, rpm_limit=30),
    "massive": ProviderConfig("massive", cost_tier=2, rpm_limit=30),
}


@dataclass
class _ProviderState:
    timestamps: deque[float] = field(default_factory=deque)
    consecutive_errors: int = 0
    cooldown_until: float = 0.0
    latency_ema_ms: float = 250.0
    last_used_ts: float = 0.0
    total_requests: int = 0
    total_failures: int = 0
    total_rate_limits: int = 0


class ProviderRouter:
    """Thread-safe cost-aware load balancer with circuit breaker and rate limiting."""

    _BACKOFF_SCHEDULE = (15.0, 30.0, 60.0, 120.0)
    _RATE_LIMIT_COOLDOWN = 60.0
    _WINDOW_SECONDS = 60.0

    def __init__(self, configs: dict[str, ProviderConfig] | None = None) -> None:
        self._configs = dict(configs or DEFAULT_PROVIDER_CONFIGS)
        self._states: dict[str, _ProviderState] = {}
        self._lock = threading.Lock()

    def _get_state(self, provider: str) -> _ProviderState:
        state = self._states.get(provider)
        if state is None:
            state = _ProviderState()
            self._states[provider] = state
        return state

    def _get_config(self, provider: str) -> ProviderConfig:
        cfg = self._configs.get(provider)
        if cfg is None:
            cfg = ProviderConfig(provider, cost_tier=1, rpm_limit=30)
            self._configs[provider] = cfg
        return cfg

    def _prune_window(self, state: _ProviderState, now: float) -> None:
        cutoff = now - self._WINDOW_SECONDS
        while state.timestamps and state.timestamps[0] < cutoff:
            state.timestamps.popleft()

    def rank_providers(
        self,
        asset: str,
        resolution: str,
        configured_fn: Callable[[str], bool],
        capabilities: dict[str, dict[str, set[str]]],
        requested: str = "auto",
    ) -> list[str]:
        """Return ordered candidate providers for (asset, resolution)."""
        if requested != "auto":
            cap = capabilities.get(requested)
            if not cap or asset not in cap["assets"] or resolution not in cap["resolutions"]:
                return []
            if not configured_fn(requested):
                return []
            return [requested]

        eligible = [
            name
            for name, cap in capabilities.items()
            if asset in cap["assets"] and resolution in cap["resolutions"] and configured_fn(name)
        ]
        if not eligible:
            return []

        now = time.monotonic()
        with self._lock:
            healthy: list[tuple[tuple, str]] = []
            cooling: list[tuple[float, str]] = []
            for name in eligible:
                st = self._get_state(name)
                cfg = self._get_config(name)
                self._prune_window(st, now)
                if st.cooldown_until > now:
                    cooling.append((st.cooldown_until, name))
                    continue
                rpm_used = len(st.timestamps)
                util = rpm_used / max(cfg.rpm_limit, 1)
                # Penalize providers at/above their soft RPM cap by bumping effective tier
                over_cap = 1 if rpm_used >= cfg.rpm_limit else 0
                # Bucket latency to 100ms increments so round-robin (last_used_ts)
                # naturally spreads load across equally fast, equal-tier providers
                lat_bucket = round(st.latency_ema_ms / 100.0)
                sort_key = (over_cap, cfg.cost_tier, round(util, 2), st.last_used_ts, lat_bucket)
                healthy.append((sort_key, name))

            if healthy:
                healthy.sort(key=lambda item: item[0])
                return [name for _, name in healthy]

            # All eligible providers are in cooldown; pick earliest recovering first
            cooling.sort(key=lambda item: item[0])
            return [name for _, name in cooling]

    def mark_attempt(self, provider: str) -> None:
        now = time.monotonic()
        with self._lock:
            st = self._get_state(provider)
            self._prune_window(st, now)
            st.timestamps.append(now)
            st.last_used_ts = now
            st.total_requests += 1

    def record_success(self, provider: str, latency_ms: float) -> None:
        with self._lock:
            st = self._get_state(provider)
            st.consecutive_errors = 0
            st.cooldown_until = 0.0
            # Exponential moving average (alpha = 0.3)
            st.latency_ema_ms = 0.7 * st.latency_ema_ms + 0.3 * max(latency_ms, 1.0)

    def record_failure(self, provider: str, is_rate_limit: bool = False) -> None:
        now = time.monotonic()
        with self._lock:
            st = self._get_state(provider)
            st.consecutive_errors += 1
            st.total_failures += 1
            if is_rate_limit:
                st.total_rate_limits += 1
                cooldown = self._RATE_LIMIT_COOLDOWN
            else:
                idx = min(st.consecutive_errors - 1, len(self._BACKOFF_SCHEDULE) - 1)
                cooldown = self._BACKOFF_SCHEDULE[idx]
            st.cooldown_until = now + cooldown

    def stats(self) -> dict[str, dict]:
        now = time.monotonic()
        out: dict[str, dict] = {}
        with self._lock:
            all_names = sorted(set(self._configs) | set(self._states))
            for name in all_names:
                cfg = self._get_config(name)
                st = self._get_state(name)
                self._prune_window(st, now)
                in_cooldown = st.cooldown_until > now
                out[name] = {
                    "cost_tier": cfg.cost_tier,
                    "rpm_limit": cfg.rpm_limit,
                    "rpm_used": len(st.timestamps),
                    "total_requests": st.total_requests,
                    "total_failures": st.total_failures,
                    "total_rate_limits": st.total_rate_limits,
                    "consecutive_errors": st.consecutive_errors,
                    "in_cooldown": in_cooldown,
                    "cooldown_remaining_s": round(max(0.0, st.cooldown_until - now), 1),
                    "latency_ema_ms": round(st.latency_ema_ms, 1),
                }
        return out

    def reset(self) -> None:
        with self._lock:
            self._states.clear()


_ROUTER: ProviderRouter | None = None
_ROUTER_LOCK = threading.Lock()


def get_router() -> ProviderRouter:
    global _ROUTER
    if _ROUTER is None:
        with _ROUTER_LOCK:
            if _ROUTER is None:
                _ROUTER = ProviderRouter()
    return _ROUTER
