"""Fixed spawn targets for bounded cancellation tests; no infrastructure access."""

import signal
from pathlib import Path
from threading import Event


def ignores_termination(input_name: str, output_name: str) -> None:
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
    Path(output_name + ".ready").touch(mode=0o600)
    Event().wait(30)  # Parent observes readiness and must terminate/kill before this.


def waits_for_heartbeat(input_name: str, output_name: str) -> None:
    """Integration-only gate released by a committed parent heartbeat."""
    from time import monotonic

    from llm_eval.worker.scoring_child import score_child

    Path(output_name + ".ready").touch(mode=0o600)
    deadline = monotonic() + 10
    release = Path(output_name + ".release")
    while not release.exists():
        if monotonic() >= deadline:
            raise RuntimeError("test heartbeat gate timed out")
        Event().wait(0.01)  # Gate-file existence, not elapsed sleep, controls release.
    score_child(input_name, output_name)


def waits_for_release(input_name: str, output_name: str) -> None:
    from time import monotonic

    from llm_eval.worker.scoring_child import score_child

    Path(output_name + ".ready").touch(mode=0o600)
    deadline = monotonic() + 10
    while not Path(output_name + ".release").exists():
        if monotonic() >= deadline:
            raise RuntimeError("test release gate timed out")
        Event().wait(0.01)
    score_child(input_name, output_name)


def result_on_termination(input_name: str, output_name: str) -> None:
    from llm_eval.evaluation.engine import EvaluationEngine  # noqa: F401 -- warm import
    from llm_eval.worker.scoring_child import score_child

    def late(signum, frame):
        score_child(input_name, output_name)
        raise SystemExit(0)

    signal.signal(signal.SIGTERM, late)
    Path(output_name + ".ready").touch(mode=0o600)
    Event().wait(30)


def invalid_input(input_name: str, output_name: str) -> None:
    from llm_eval.worker.scoring_child import score_child

    Path(input_name).write_text("{}")
    score_child(input_name, output_name)
