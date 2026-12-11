"""Gateway reliability policy — THIS is the file you edit (Parts B and C).

The frozen gateway (vlab/gateway.py) imports this module and calls the hooks
below on every request. Each value below is justified with a measurement in
submission/REPORT.md (Parts B, C, D).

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
    "fallback_model": "fallback-small",  # degrade to the small model instead of failing
    "max_attempts": 3,               # total tries per model: 1 call + 2 retries
    "request_timeout_s": 3.0,        # a provider call slower than this already blew the TTFT SLO
    "max_inflight": 12,              # 6 decode slots on main-large x ~2 -> queue wait stays < SLO
    "tenant_rate_per_s": 10.0,       # > normal shop load (8-9 req/s); noisy capped at 10 so 10 + 5 ~ 15 req/s capacity
    "tenant_burst": 20,             # 2 s of a tenant's rate, absorbs Poisson bursts
    "breaker_failure_threshold": 5,  # consecutive failures that open the breaker
    "breaker_reset_s": 2.0,          # open time before one half-open probe
}

BACKOFF_BASE_S = 0.05     # first retry waits U(0, 50 ms)
BACKOFF_CAP_S = 0.4       # never sleep more than 400 ms on our own backoff
RETRY_AFTER_MAX_S = 2.0   # honour retry-after up to this, never longer (only used if 429 is made retryable)
SHED_P95_TTFT_MS = 700.0  # shed when recent p95 TTFT is about to cross the 800 ms SLO

# 429 is deliberately NOT retried: retry-after from the provider is >= 1 s, so a
# retried 429 succeeds only after the 800 ms TTFT target (measured in REPORT B3).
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
    """Only transient provider failures: 5xx and gateway timeout (504).
    400/401/403/404/422 are deterministic: the same request fails the same way.
    429 fails fast (see RETRYABLE) so the client gets the error within the SLO."""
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
    """Refill `rate_per_s` tokens per second up to `burst`; one token per request.
    Thread-safe. Starts with one second of tokens (not the full burst) so a
    tenant that floods from t=0 cannot dump 2 s of load on the shared queue."""

    def __init__(self, rate_per_s: float, burst: int):
        self.rate_per_s = float(rate_per_s)
        self.burst = float(burst)
        self.tokens = min(float(burst), self.rate_per_s)
        self.ts = now()
        self.lock = threading.Lock()

    def allow(self) -> bool:
        with self.lock:
            t = now()
            self.tokens = min(self.burst, self.tokens + (t - self.ts) * self.rate_per_s)
            self.ts = t
            if self.tokens >= 1.0:
                self.tokens -= 1.0
                return True
            return False


# --------------------------------------------------------------------------
# C2 · Admission control / load shedding
# --------------------------------------------------------------------------
def should_shed(inflight: int, recent_p95_ttft_ms: float | None) -> bool:
    """Answer 503 now instead of queueing a request that will miss the SLO.
    Hard cap on concurrency, plus latency guard: when the recent p95 TTFT is
    near the SLO, admit only up to 3/4 of the cap."""
    if inflight >= CONFIG["max_inflight"]:
        return True
    if recent_p95_ttft_ms is not None and recent_p95_ttft_ms > SHED_P95_TTFT_MS:
        return inflight >= (3 * CONFIG["max_inflight"]) // 4
    return False


def now() -> float:
    return time.monotonic()
