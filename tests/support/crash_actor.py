"""Test-only one-shot actor. Credentials use inherited env, never argv/stdout."""

import json
import os
import sys

from sqlalchemy import event
from sqlalchemy.engine import make_url

from llm_eval.config import DatabaseSettings
from llm_eval.db.session import build_engine, build_session_factory
from llm_eval.dispatch.publisher import RedisSettings, RedisStreamPublisher
from llm_eval.dispatch.service import DispatcherSettings, OutboxDispatcher
from llm_eval.evaluation import relevance
from llm_eval.persistence import jobs as repository
from llm_eval.services.worker_jobs import WorkerJobService
from llm_eval.worker.consumer import RedisStreamConsumer, WorkerSettings
from llm_eval.worker.service import JaccardWorker


def main() -> None:
    payload = json.loads(sys.stdin.readline())
    boundary = payload["boundary"]
    raw = os.environ["LLM_EVAL_INTEGRATION_DATABASE_URL"]
    url = make_url(raw)
    if (
        url.database != "llm_eval_test"
        or url.host != "127.0.0.1"
        or url.port != 55432
        or url.query
    ):
        raise ValueError("invalid test target")
    stream, group = payload["stream"], payload["group"]
    if not stream.startswith("llm-eval:test:pending:") or not group.startswith(
        "pending-"
    ):
        raise ValueError("invalid test namespace")
    engine = build_engine(DatabaseSettings(database_url=raw))
    sessions = build_session_factory(engine)
    publisher = RedisStreamPublisher(
        RedisSettings(
            port=56380, password=os.environ["LLM_EVAL_REDIS_INTEGRATION_PASSWORD"]
        ),
        stream,
    )

    def pause():
        print("READY " + boundary, flush=True)
        if sys.stdin.readline().strip() != "CONTINUE":
            raise RuntimeError("actor was not resumed")

    try:
        if boundary in {"dispatcher_before_publish", "dispatcher_after_publish"}:
            publish = publisher.publish

            def fault(envelope):
                if boundary == "dispatcher_before_publish":
                    pause()
                message_id = publish(envelope)
                if boundary == "dispatcher_after_publish":
                    pause()
                return message_id

            publisher.publish = fault
            OutboxDispatcher(
                sessions, publisher, DispatcherSettings(dispatcher_id="crash-child")
            ).dispatch_once()
            print("DONE published", flush=True)
            return
        consumer = RedisStreamConsumer(
            publisher.client,
            WorkerSettings(
                worker_id="crash-child", stream=stream, group=group, block_ms=1
            ),
        )
        execution = WorkerJobService(sessions)
        worker = JaccardWorker(consumer, execution)
        if boundary in {"before_claim", "after_claim"}:
            claim = execution.claim_event

            def fault_claim(*args):
                if boundary == "before_claim":
                    pause()
                result = claim(*args)
                if boundary == "after_claim":
                    pause()
                return result

            execution.claim_event = fault_claim
        elif boundary == "during_evaluation":
            findall = relevance.re.findall
            tokenizations = 0

            def fault_findall(pattern, value, *args, **kwargs):
                nonlocal tokenizations
                tokens = findall(pattern, value, *args, **kwargs)
                if pattern == r"[a-z0-9]+":
                    tokenizations += 1
                    if tokenizations == 1:
                        # The real Jaccard function is mid-tokenization on-stack.
                        pause()
                return tokens

            relevance.re.findall = fault_findall
        elif boundary == "before_result_commit":
            insert = repository.insert_result

            def tag_result(session, values):
                result = insert(session, values)  # Real INSERT has executed.
                session.info["pause_before_commit"] = True
                return result

            repository.insert_result = tag_result

            def before_commit(session):
                if session.info.get("pause_before_commit"):
                    pause()

            event.listen(sessions.class_, "before_commit", before_commit)
        elif boundary == "after_commit_before_ack":
            acknowledge = consumer.acknowledge

            def fault_ack(message):
                pause()
                return acknowledge(message)

            consumer.acknowledge = fault_ack
        else:
            raise ValueError("unknown boundary")
        report = worker.run_once()
        print("DONE " + report.outcome, flush=True)
    finally:
        publisher.close()
        engine.dispose()


if __name__ == "__main__":
    try:
        main()
    except Exception:
        print("ACTOR_ERROR", flush=True)
        sys.exit(2)
