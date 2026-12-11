"""Gateway reliability policy — THIS is the file you edit (Parts B and C).

The frozen gateway (vlab/gateway.py) imports this module and calls the hooks
below on every request. The starter version runs, but it is naive on purpose:
no retry, no circuit breaker, no per-tenant limit, no load shedding. Measure
it first (`make baseline`, `make chaos`), then improve one hook at a time and
measure again. Keep every change you can justify with a number.

Rules: standard library only; do not import from vlab/; keep hook signatures.
"""
from __future__ import annotations

import random
import threading
import time

# --------------------------------------------------------------------------
# Tunables. The lab reads these; justify each value in REPORT.md.
# --------------------------------------------------------------------------
CONFIG = {
    "primary_model": "main-large",
    "fallback_model": "fallback-small",          # e.g. "fallback-small"; None = no fallback
    "max_attempts": 3,               # total tries per model (1 = no retry)
    "request_timeout_s": 10.0,       # per provider call
    "max_inflight": 1000,            # gateway concurrency cap (C)
    "tenant_rate_per_s": 1000.0,     # token-bucket refill per tenant, requests/s (C)
    "tenant_burst": 1000,            # token-bucket capacity per tenant (C)
    "breaker_failure_threshold": 5,  # consecutive failures that open the breaker (B)
    "breaker_reset_s": 2.0,          # how long the breaker stays open (B)
}


# --------------------------------------------------------------------------
# B1
BACKOFF_BASE_S = 0.05     # first retry waits U(0, 50 ms)
BACKOFF_CAP_S = 0.4       # never sleep more than 400 ms on our own backoff
RETRY_AFTER_MAX_S = 2.0   # honour retry-after up to this, never longer
SHED_P95_TTFT_MS = 700.0  # shed when recent p95 TTFT is about to cross the 800 ms SLO

RETRYABLE = {429, 500, 502, 503, 504}


# --------------------------------------------------------------------------
# B1 · Retry with backoff
# --------------------------------------------------------------------------
def backoff_delay(attempt: int, retry_after_s: float | None, rng: random.Random) -> float:
    """Seconds to wait before retry number `attempt` (1 = first retry).

    Exponential backoff with full jitter: U(0, min(cap, base * 2^(attempt-1))).
    When the provider sent `retry-after` (429), wait at least that long (an
    earlier retry is guaranteed to be refused and only burns the key's quota),
    but never more than RETRY_AFTER_MAX_S.
    """
    jitter = rng.uniform(0.0, min(BACKOFF_CAP_S, BACKOFF_BASE_S * (2 ** (attempt - 1))))
    if retry_after_s is not None:
        return min(RETRY_AFTER_MAX_S, retry_after_s) + jitter * 0.25
    return jitter


def is_retryable(status: int) -> bool:
    """Only transient failures: 429 (quota refills), 5xx/timeout (provider hiccup).
    400/401/403/404/422 are deterministic: the same request fails the same way."""
    return status in RETRYABLE


# --------------------------------------------------------------------------
# B2 · Circuit breaker (one instance per model)
# --------------------------------------------------------------------------
class CircuitBreaker:
    """closed -> open after N consecutive failures -> half-open after `reset_s`
    (exactly one probe goes through) -> closed on success / open on failure."""

    def __init__(self, failure_threshold: int, reset_s: float):
        self.failure_threshold = failure_threshold
        self.reset_s = reset_s
        self.state = "closed"
        self.failures = 0
        self.opened_at = 0.0
        self.probe_inflight = False
        self.lock = threading.Lock()

    def allow(self) -> bool:
        with self.lock:
            if self.state == "closed":
                return True
            if self.state == "open":
                if now() - self.opened_at >= self.reset_s:
                    self.state = "half_open"
                    self.probe_inflight = True
                    return True
                return False
            # half_open: only the single probe is allowed
            if not self.probe_inflight:
                self.probe_inflight = True
                return True
            return False

    def record(self, success: bool) -> None:
        with self.lock:
            if success:
                self.state = "closed"
                self.failures = 0
                self.probe_inflight = False
                return
            self.failures += 1
            if self.state == "half_open" or self.failures >= self.failure_threshold:
                self.state = "open"
                self.opened_at = now()
                self.probe_inflight = False


# --------------------------------------------------------------------------
# C1 · Per-tenant token bucket
# --------------------------------------------------------------------------
class TokenBucket:
    """Requests-per-second limit for one tenant. The starter allows everything.
    TODO: refill `rate_per_s` tokens per second up to `burst`; take one per
    request; must be thread-safe (the gateway is multi-threaded)."""

    def __init__(self, rate_per_s: float, burst: int):
        self.rate_per_s = rate_per_s
        self.burst = burst
        self.lock = threading.Lock()

    def allow(self) -> bool:
        return True


# --------------------------------------------------------------------------
# C2 · Admission control / load shedding
# --------------------------------------------------------------------------
def should_shed(inflight: int, recent_p95_ttft_ms: float | None) -> bool:
    """Called before a request is admitted. Return True to answer 503 now
    (fast failure) instead of queueing a request that will miss the SLO anyway.
    `inflight` = requests currently inside the gateway; `recent_p95_ttft_ms` =
    p95 TTFT of the last ~50 completed requests (None until enough data).
    TODO: shed on CONFIG["max_inflight"] and/or on latency."""
    return False


def now() -> float:
    return time.monotonic()
