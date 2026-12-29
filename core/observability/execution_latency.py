"""Bounded, process-local stage timers. No network or file I/O on the order path."""

from __future__ import annotations

import asyncio
import json
import math
import os
import threading
import time
from collections import deque
from functools import wraps
from inspect import iscoroutinefunction
from pathlib import Path

from loguru import logger

DIRECTORY = Path(__file__).resolve().parents[2] / "runtime" / "execution_latency"


class Recorder:
    def __init__(self, capacity=4096):
        self.capacity = capacity
        self._lock = threading.Lock()
        self._series = {}
        self._totals = {}
        self._last = {}

    def observe(self, stage, ns, outcome="ok"):
        # Labels are constants at call sites; never include account, order or exception text.
        key = f"{stage}.{outcome}"
        with self._lock:
            if key not in self._series:
                self._series[key] = deque(maxlen=self.capacity)
                self._totals[key] = 0
            self._series[key].append(ns)
            self._totals[key] += 1
            self._last[key] = time.time_ns() // 1_000_000

    def snapshot(self):
        with self._lock:
            rows = [
                (key, list(samples), self._totals[key], self._last[key])
                for key, samples in self._series.items()
            ]
        result = {}
        for key, samples, count, last in rows:
            samples.sort()
            result[key] = {
                "count": count,
                "window_count": len(samples),
                "last_ms_utc": last,
                **{f"p{q}_ms": samples[math.ceil(q * len(samples) / 100) - 1] / 1e6 for q in (50, 95, 99)},
                "max_ms": samples[-1] / 1e6,
            }
        return result


metrics = Recorder()


class Span:
    """Time one operation including awaits, not the time until a subsequent fill."""

    def __init__(self, stage):
        self.stage = stage
        self.outcome = "ok"

    def __enter__(self):
        self.start = time.perf_counter_ns()
        return self

    def __exit__(self, typ, exc, tb):
        duration = time.perf_counter_ns() - self.start
        if typ:
            self.outcome = (
                "cancelled"
                if issubclass(typ, asyncio.CancelledError)
                else "timeout"
                if issubclass(typ, TimeoutError)
                else "error"
            )
        try:
            metrics.observe(self.stage, duration, self.outcome)
        except Exception:
            # A broken recorder must never convert a successful submit into a retry.
            pass


def timed(stage):
    def decorate(fn):
        if iscoroutinefunction(fn):

            @wraps(fn)
            async def asynchronous(*args, **kwargs):
                with Span(stage):
                    return await fn(*args, **kwargs)

            return asynchronous

        @wraps(fn)
        def synchronous(*args, **kwargs):
            with Span(stage):
                return fn(*args, **kwargs)

        return synchronous

    return decorate


def received_ticks(tickers, wall_ns):
    """Uncorrected event age is a signed diagnostic, NOT transport time. Never invent a venue timestamp."""
    if isinstance(tickers, dict):
        for tick in tickers.values():
            ts = tick.get("timestamp") if isinstance(tick, dict) else None
            if isinstance(ts, (int, float)) and 0 < ts < 10**14:
                try:
                    metrics.observe(
                        "market.raw_wall_minus_exchange", wall_ns - int(ts * 1_000_000), "uncalibrated"
                    )
                except Exception:
                    return


def read_monitors(directory=DIRECTORY):
    result = {}
    for role in ("web", "ledger"):
        try:
            monitor = json.loads((directory / f"{role}.json").read_bytes())
            age = time.time_ns() // 1_000_000 - monitor["written_ms"]
            result[role] = {**monitor, "age_ms": age, "stale": not 0 <= age < 30_000}
        except (OSError, TypeError, KeyError, ValueError):
            result[role] = {"stale": True, "series": {}}
    return result


def publish(role, directory=DIRECTORY):
    directory.mkdir(parents=True, exist_ok=True)
    data = {
        "process": role,
        "pid": os.getpid(),
        "written_ms": time.time_ns() // 1_000_000,
        "window_capacity": metrics.capacity,
        "series": metrics.snapshot(),
    }
    temp = directory / f"{role}.{os.getpid()}.tmp"
    temp.write_text(json.dumps(data, allow_nan=False), encoding="utf-8")
    temp.replace(directory / f"{role}.json")


async def reporter(stop, role):
    while not stop.is_set():
        try:
            await asyncio.to_thread(publish, role)
        except OSError as exc:
            logger.warning("Latency snapshot unavailable: {}", type(exc).__name__)
        try:
            await asyncio.wait_for(stop.wait(), timeout=10)
        except TimeoutError:
            pass
