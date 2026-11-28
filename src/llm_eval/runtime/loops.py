"""Thin stop-aware loops around bounded services, without lifecycle duplication."""

import math
from queue import SimpleQueue
from random import uniform
from threading import Thread
from typing import Callable

import psycopg
from redis.exceptions import AuthenticationError, AuthorizationError, BusyLoadingError
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import TimeoutError as RedisTimeoutError
from sqlalchemy.exc import OperationalError
from sqlalchemy.exc import TimeoutError as PoolTimeoutError

from llm_eval.dispatch.reconciliation import OutboxReconciler
from llm_eval.dispatch.service import OutboxDispatcher
from llm_eval.runtime.config import RuntimeRole, RuntimeSettings
from llm_eval.runtime.control import StopToken
from llm_eval.services.recovery import RecoveryService


class RuntimeOutage(RuntimeError):
    """Known transient error stripped of raw dependency diagnostics."""


class RuntimeLoopError(RuntimeError):
    """Fatal runtime failure; never contains raw dependency diagnostics."""


def authorize(settings: RuntimeSettings, role: RuntimeRole) -> RuntimeSettings:
    # Revalidate copies too: a caller cannot enable a model_copy without its gate.
    checked = RuntimeSettings.model_validate(settings.model_dump())
    checked.require_authorization()
    if checked.role != role:
        raise ValueError("runtime role mismatch")
    return checked


def transient(error: Exception) -> bool:
    if isinstance(error, RuntimeOutage):
        return True
    if isinstance(error, (AuthenticationError, AuthorizationError)):
        return False
    if isinstance(
        error,
        (RedisConnectionError, RedisTimeoutError, BusyLoadingError, PoolTimeoutError),
    ):
        return True
    if not isinstance(error, OperationalError):
        return False
    state = getattr(error.orig, "sqlstate", None)
    if state is not None:
        return state.startswith("08") or state in {
            "40001",
            "40P01",
            "55P03",
            "53300",
            "57P01",
            "57P02",
            "57P03",
        }
    return error.connection_invalidated or isinstance(
        error.orig, psycopg.OperationalError
    )


def outage_delay(
    settings: RuntimeSettings, failures: int, jitter: Callable[[float, float], float]
) -> float:
    upper = min(
        settings.outage_backoff_cap_seconds,
        settings.outage_backoff_base_seconds * 2 ** min(failures - 1, 30),
    )
    lower = max(0.05, upper / 2)
    delay = jitter(lower, upper)
    if not math.isfinite(delay) or not lower <= delay <= upper:
        raise ValueError("outage jitter outside bounds")
    return delay


def _repeat(
    operation: Callable[[], object],
    stop: StopToken,
    settings: RuntimeSettings,
    pause: Callable[[object], float],
    jitter: Callable[[float, float], float],
) -> None:
    failures = 0
    while not stop.requested:
        try:
            result = operation()  # Service closes its sessions before returning.
        except Exception as error:
            if not transient(error):
                raise RuntimeLoopError("Runtime operation failed.") from None
            failures = min(failures + 1, 31)
            delay = outage_delay(settings, failures, jitter)
        else:
            failures = 0
            delay = pause(result)
        if stop.requested:
            break
        stop.wait(delay)  # Never wait with a service session/transaction open.


def run_dispatcher(
    settings: RuntimeSettings,
    dispatcher: OutboxDispatcher,
    stop: StopToken,
    *,
    jitter: Callable[[float, float], float] = uniform,
) -> None:
    settings = authorize(settings, RuntimeRole.DISPATCHER)
    _repeat(
        dispatcher.dispatch_once,
        stop,
        settings,
        lambda result: (
            settings.dispatcher_active_wait_seconds
            if result.published
            else settings.wait_seconds
        ),
        jitter,
    )


def run_maintenance(
    settings: RuntimeSettings,
    recovery: RecoveryService,
    reconciler: OutboxReconciler,
    stop: StopToken,
    *,
    jitter: Callable[[float, float], float] = uniform,
) -> None:
    settings = authorize(settings, RuntimeRole.MAINTENANCE)
    if stop.requested:
        return
    errors = SimpleQueue()

    def scheduled(operation, interval):
        try:
            _repeat(operation, stop, settings, lambda result: interval, jitter)
        except Exception:
            errors.put(True)
            stop.request()

    threads = [
        Thread(
            target=scheduled,
            args=(recovery.recover_once, settings.recovery_interval_seconds),
            name="llm-eval-lease-recovery",
            daemon=False,
        ),
        Thread(
            target=scheduled,
            args=(reconciler.reconcile_once, settings.reconciliation_interval_seconds),
            name="llm-eval-outbox-reconciliation",
            daemon=False,
        ),
    ]
    started = []
    try:
        for thread in threads:
            if stop.requested:
                break
            thread.start()
            started.append(thread)
        for thread in started:
            thread.join()
    finally:
        stop.request()
        for thread in started:
            thread.join()
    if not errors.empty():
        raise RuntimeLoopError("Maintenance runtime failed.") from None
