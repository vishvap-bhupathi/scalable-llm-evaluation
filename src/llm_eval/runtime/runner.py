"""Explicit process-local resources and lifecycle; imports never start a loop."""

from redis import Redis
from sqlalchemy import create_engine

from llm_eval.db.session import build_session_factory
from llm_eval.dispatch.inspection import RedisStreamInspector
from llm_eval.dispatch.publisher import (
    RedisSettings,
    RedisStreamPublisher,
    build_redis_client,
)
from llm_eval.dispatch.reconciliation import OutboxReconciler, ReconciliationReport
from llm_eval.dispatch.service import (
    DispatcherSettings,
    DispatchReport,
    OutboxDispatcher,
)
from llm_eval.runtime.config import RuntimeRole, RuntimeSettings
from llm_eval.runtime.control import StopToken, process_identity
from llm_eval.runtime.loops import (
    RuntimeLoopError,
    authorize,
    run_dispatcher,
    run_maintenance,
)
from llm_eval.runtime.validation import RuntimeValidationError, validate_resources
from llm_eval.runtime.worker import run_worker
from llm_eval.services.reconciliation import (
    ReconciliationService,
    ReconciliationSettings,
)
from llm_eval.services.recovery import RecoveryService, RecoverySettings
from llm_eval.services.worker_jobs import WorkerJobService
from llm_eval.worker.consumer import RedisStreamConsumer, WorkerSettings
from llm_eval.worker.heartbeat import HeartbeatController, HeartbeatSettings
from llm_eval.worker.pending import PendingRecovery, PendingSettings
from llm_eval.worker.service import JaccardWorker
from llm_eval.worker.supervision import ScoringSupervisor


def run_runtime(settings: RuntimeSettings, stop: StopToken) -> None:
    settings = authorize(settings, settings.role)
    if stop.requested:
        return
    try:
        validate_resources(settings)
    except RuntimeValidationError:
        raise
    except Exception:
        raise RuntimeLoopError("Runtime startup validation failed.") from None
    if stop.requested:
        return
    engine = transport = None
    try:
        engine = create_engine(
            settings.database_url.get_secret_value(),
            echo=False,
            hide_parameters=True,
            pool_size=2 if settings.role == RuntimeRole.MAINTENANCE else 1,
            max_overflow=0,
            pool_timeout=3,
            pool_pre_ping=True,
            connect_args={
                "connect_timeout": 3,
                "options": "-c timezone=UTC -c statement_timeout=2000 "
                "-c lock_timeout=1000",
            },
        )
        sessions = build_session_factory(engine)
        identity = process_identity(settings.role)
        redis = RedisSettings(
            host=settings.redis_host,
            port=settings.redis_port,
            password=settings.redis_password,
        )
        if settings.role == RuntimeRole.DISPATCHER:
            transport = RedisStreamPublisher(redis, settings.stream)
            dispatcher = OutboxDispatcher(
                sessions,
                transport,
                DispatcherSettings(
                    dispatcher_id=identity, batch_size=settings.dispatcher_batch_size
                ),
            )

            class CheckedDispatcher:
                def dispatch_once(self) -> DispatchReport:
                    _redis_identity(transport.client, settings)
                    return dispatcher.dispatch_once()

            run_dispatcher(settings, CheckedDispatcher(), stop)
        elif settings.role == RuntimeRole.WORKER:
            transport = build_redis_client(redis)
            jobs = WorkerJobService(
                sessions, execution_timeout_seconds=settings.worker_execution_seconds
            )
            heartbeats = HeartbeatController(
                jobs,
                HeartbeatSettings(
                    interval_seconds=settings.worker_heartbeat_seconds,
                    lease_seconds=settings.worker_lease_seconds,
                ),
            )
            supervisor = ScoringSupervisor(
                jobs,
                heartbeats,
                stop,
                poll_seconds=settings.worker_poll_seconds,
                drain_seconds=settings.worker_drain_seconds,
                termination_seconds=settings.worker_termination_seconds,
            )
            consumer = RedisStreamConsumer(
                transport,
                WorkerSettings(
                    worker_id=identity,
                    stream=settings.stream,
                    group=settings.group,
                    lease_seconds=settings.worker_lease_seconds,
                ),
            )
            worker = JaccardWorker(
                consumer,
                jobs,
                heartbeats=heartbeats,
                scoring=supervisor.evaluate,
                stop=stop,
            )
            pending = PendingRecovery(worker, PendingSettings(batch_size=1), stop=stop)
            run_worker(
                settings,
                worker,
                pending,
                stop,
                lambda: _redis_identity(transport, settings),
            )
        else:
            transport = build_redis_client(redis)
            recovery = RecoveryService(
                sessions, RecoverySettings(batch_size=settings.recovery_batch_size)
            )
            reconciler = OutboxReconciler(
                ReconciliationService(
                    sessions,
                    ReconciliationSettings(
                        reconciler_id=identity,
                        batch_size=settings.reconciliation_batch_size,
                    ),
                ),
                RedisStreamInspector(
                    transport,
                    WorkerSettings(
                        worker_id=identity, stream=settings.stream, group=settings.group
                    ),
                ),
            )

            class CheckedReconciler:
                def reconcile_once(self) -> ReconciliationReport:
                    _redis_identity(transport, settings)
                    return reconciler.reconcile_once()

            run_maintenance(settings, recovery, CheckedReconciler(), stop)
    except (RuntimeValidationError, RuntimeLoopError):
        raise
    except Exception:
        raise RuntimeLoopError("Runtime startup or execution failed.") from None
    finally:
        try:
            if transport is not None:
                transport.close()
        except Exception:
            raise RuntimeLoopError("Runtime cleanup failed.") from None
        finally:
            if engine is not None:
                try:
                    engine.dispose()
                except Exception:
                    raise RuntimeLoopError("Runtime cleanup failed.") from None


def _redis_identity(client: Redis, settings: RuntimeSettings) -> None:
    info = client.info("server")
    if (
        not isinstance(info, dict)
        or info.get("run_id") != settings.expected_redis_run_id
    ):
        raise RuntimeValidationError("Redis identity mismatch.")
