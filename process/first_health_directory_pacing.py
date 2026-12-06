# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Adaptive AIMD concurrency, rate pacing, and outage probing for 50-egress First Health fetches."""

from __future__ import annotations

import asyncio
import time
from collections import deque
from contextlib import asynccontextmanager

from process.first_health_directory_contract import (
    MAX_PROXY_CONCURRENCY,
    MAX_REQUESTS_PER_SECOND,
    PROXY_RATE_PER_SLOT,
    require,
)


class FirstHealthAdaptiveSlots:
    """Scale concurrency across a 50-egress proxy pool under health and halve immediately on throttling."""

    RESPONSE_WINDOW_SIZE = 48
    MIN_TRANSIENT_SAMPLE = 16
    TRANSIENT_FAILURE_PERCENT = 8
    CONSECUTIVE_TRANSIENT_LIMIT = 4
    MAX_TRANSIENT_FLOOR = 10
    MAX_SATURATION_GAP_SECONDS = 1.5
    MIN_SATURATED_SECONDS = 20.0
    MIN_HEALTHY_RESPONSES = 12
    OUTAGE_SAMPLE_SIZE = 24
    OUTAGE_FAILURE_COUNT = 21
    PROBE_DELAYS = (30.0, 60.0, 120.0)
    MAX_CAPACITY = 128
    MAX_RPS_CEILING = 256.0

    def __init__(
        self,
        *,
        capacity: int = MAX_PROXY_CONCURRENCY,
        initial_limit: int = 50,
        max_rps: float = MAX_REQUESTS_PER_SECOND,
        rate_per_slot: float = PROXY_RATE_PER_SLOT,
        fixed_interval: float | None = None,
        clock=time.monotonic,
    ):
        require(
            type(capacity) is int
            and 1 <= capacity <= self.MAX_CAPACITY
            and type(initial_limit) is int
            and 1 <= initial_limit <= capacity
            and isinstance(max_rps, (int, float))
            and 0.0 < float(max_rps) <= self.MAX_RPS_CEILING
            and isinstance(rate_per_slot, (int, float))
            and float(rate_per_slot) > 0.0
            and (fixed_interval is None or (isinstance(fixed_interval, (int, float)) and float(fixed_interval) >= 0.0)),
            "first_health_pacing_configuration_invalid",
        )
        self.capacity = capacity
        self.limit = initial_limit
        self.max_rps = float(max_rps)
        self.rate_per_slot = float(rate_per_slot)
        self.fixed_interval = None if fixed_interval is None else float(fixed_interval)
        self.clock = clock
        self.active = 0
        self.waiters = 0
        self.started = 0
        self.completed = 0
        self.reductions = 0
        self.recoveries = 0
        self.throttled_responses = 0
        self.transient_failures = 0
        self.outage_epoch = 0
        self.outage_probes = 0
        self.probe_after: float | None = None
        self._probe_attempt = 0
        self._condition = asyncio.Condition()
        self._pace_lock = asyncio.Lock()
        self._outage_lock = asyncio.Lock()
        self._next_send_at = -float("inf")
        self.recent_outcomes: deque[str] = deque(maxlen=self.RESPONSE_WINDOW_SIZE)
        self.outage_samples: deque[bool] = deque(maxlen=self.OUTAGE_SAMPLE_SIZE)
        self._reset_health()

    def _reset_health(self):
        self.saturated_seconds = 0.0
        self.saturated_since: float | None = None
        self.last_saturated_at: float | None = None

    @property
    def is_in_outage(self) -> bool:
        """Return whether sustained origin failures have engaged serialized outage probing."""
        return self.probe_after is not None

    def set_phase_capacity(self, capacity: int, *, initial_limit: int | None = None):
        """Adjust concurrency ceiling between heavy state-page sweeps and fast detail lookups."""
        resolved_capacity = max(1, min(int(capacity), self.MAX_CAPACITY))
        target_limit = resolved_capacity if initial_limit is None else int(initial_limit)
        self.capacity = resolved_capacity
        self.limit = max(1, min(resolved_capacity, target_limit))
        self.recent_outcomes.clear()
        self._reset_health()

    @property
    def effective_rps(self) -> float:
        """Return the current global dispatch rate cap bounded by max_rps."""
        if self.fixed_interval is not None:
            return self.max_rps if self.fixed_interval == 0.0 else min(self.max_rps, 1.0 / self.fixed_interval)
        return min(self.max_rps, self.limit * self.rate_per_slot)

    @property
    def effective_interval(self) -> float:
        """Return the minimum dispatch spacing between consecutive requests."""
        if self.fixed_interval is not None:
            return self.fixed_interval
        return 1.0 / max(0.5, self.effective_rps)

    @asynccontextmanager
    async def acquire_slot(self):
        """Admit one request within the current adaptive concurrency limit."""
        async with self._condition:
            self.waiters += 1
            try:
                await self._condition.wait_for(lambda: self.active < self.limit)
                if self.active == 0 and self.waiters <= 1:
                    self._reset_health()
                self.active += 1
                self.started += 1
                now = self.clock()
                epoch = self.reductions + self.recoveries
                sent_limit = self.limit
                if self.active >= self.limit and self.saturated_since is None:
                    self.saturated_since = now
            finally:
                self.waiters -= 1
        try:
            yield epoch, sent_limit
        finally:
            async with self._condition:
                now = self.clock()
                self._flush_saturation(now)
                self.active -= 1
                self.completed += 1
                if self.active < self.limit:
                    self.saturated_since = None
                self._condition.notify_all()

    async def reserve_send_delay(self) -> float:
        """Reserve the next paced dispatch slot and return seconds to wait."""
        async with self._pace_lock:
            now = self.clock()
            interval = self.effective_interval
            scheduled = max(now, self._next_send_at)
            self._next_send_at = scheduled + interval
            return max(0.0, scheduled - now)

    async def wait_outage_probe(self, wait_fn):
        """Serialize callers during a sustained 5xx outage so only one probe runs."""
        if self.probe_after is None:
            return
        async with self._outage_lock:
            if self.probe_after is None:
                return
            remaining = self.probe_after - self.clock()
            if remaining > 0.0:
                await wait_fn(remaining)
            self.outage_probes += 1
            self._probe_attempt = min(self._probe_attempt + 1, len(self.PROBE_DELAYS) - 1)
            self.probe_after = self.clock() + self.PROBE_DELAYS[self._probe_attempt]

    def _flush_saturation(self, now: float):
        if self.saturated_since is not None:
            self.saturated_seconds += max(0.0, now - self.saturated_since)
            self.saturated_since = now if self.active >= self.limit else None
            self.last_saturated_at = now

    def observe_outcome(self, outcome: str, *, send_epoch: int, send_limit: int, now: float | None = None):
        """Apply AIMD reduction, outage pause, or saturation-gated additive recovery."""
        observed_at = self.clock() if now is None else now
        self._flush_saturation(observed_at)
        is_current_epoch = send_epoch == self.reductions + self.recoveries
        if outcome == "throttle":
            self.throttled_responses += 1
            if is_current_epoch or send_limit <= self.limit:
                self._back_off(floor=1)
            return
        if outcome == "transient":
            self.transient_failures += 1
            self.outage_samples.append(True)
            self._maybe_enter_outage(observed_at)
            if not is_current_epoch:
                return
            self.recent_outcomes.append("transient")
            if self._has_excess_transient_failures():
                self._back_off(floor=min(self.MAX_TRANSIENT_FLOOR, max(1, self.capacity // 8)))
            return
        if outcome == "healthy":
            self.outage_samples.append(False)
            if self.probe_after is not None:
                self.probe_after = None
                self._probe_attempt = 0
                self.outage_samples.clear()
            if not is_current_epoch:
                return
            self.recent_outcomes.append("healthy")
            self._try_recover(observed_at)

    def _maybe_enter_outage(self, now: float):
        if self.probe_after is not None or len(self.outage_samples) < self.OUTAGE_SAMPLE_SIZE:
            return
        if sum(1 for failed in self.outage_samples if failed) >= self.OUTAGE_FAILURE_COUNT:
            self.outage_epoch += 1
            self._probe_attempt = 0
            self.probe_after = now + self.PROBE_DELAYS[0]

    def _has_excess_transient_failures(self) -> bool:
        window = self.recent_outcomes
        failures = window.count("transient")
        has_sustained = (
            len(window) >= self.MIN_TRANSIENT_SAMPLE and failures * 100 >= len(window) * self.TRANSIENT_FAILURE_PERCENT
        )
        tail = self.CONSECUTIVE_TRANSIENT_LIMIT
        return has_sustained or list(window)[-tail:] == ["transient"] * tail

    def _try_recover(self, now: float):
        successes = self.recent_outcomes.count("healthy")
        total = len(self.recent_outcomes)
        is_recently_saturated = (
            self.last_saturated_at is not None and now - self.last_saturated_at <= self.MAX_SATURATION_GAP_SECONDS
        )
        if (
            self.limit < self.capacity
            and (self.waiters > 0 or self.active >= self.limit)
            and is_recently_saturated
            and successes >= self.MIN_HEALTHY_RESPONSES
            and successes * 5 >= total * 4
            and self.saturated_seconds >= self.MIN_SATURATED_SECONDS
        ):
            self.limit = min(self.capacity, self.limit + max(4, self.limit // 5))
            self.recoveries += 1
            self.recent_outcomes.clear()
            self._reset_health()

    def _back_off(self, *, floor: int):
        self.recent_outcomes.clear()
        self._reset_health()
        if self.limit > floor:
            self.limit = max(floor, self.limit // 2)
            self.reductions += 1

    def snapshot(self) -> dict[str, int | float]:
        """Return bounded numeric AIMD metrics for run progress and completion proofs."""
        return {
            "capacity": self.capacity,
            "limit": self.limit,
            "max_rps": round(self.max_rps, 2),
            "effective_rps": round(self.effective_rps, 2),
            "started": self.started,
            "completed": self.completed,
            "reductions": self.reductions,
            "recoveries": self.recoveries,
            "throttled_responses": self.throttled_responses,
            "transient_failures": self.transient_failures,
            "outage_pauses": self.outage_epoch,
            "outage_probes": self.outage_probes,
        }
