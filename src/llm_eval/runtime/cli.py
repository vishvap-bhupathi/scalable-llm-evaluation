"""Explicit validation and opt-in dispatcher/maintenance entry points."""

import argparse
import sys

from llm_eval.runtime.config import RuntimeRole, RuntimeSettings
from llm_eval.runtime.control import StopToken, stop_signals
from llm_eval.runtime.runner import run_runtime
from llm_eval.runtime.validation import validate_resources


def role_main(role: RuntimeRole, argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description=f"{role.value} runtime; disabled unless explicitly authorized"
    )
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument(
        "--check-config",
        action="store_true",
        help="Validate settings without opening connections",
    )
    mode.add_argument(
        "--validate-only",
        action="store_true",
        help="Read-only resource identity validation; requires authorization",
    )
    mode.add_argument(
        "--run", action="store_true", help="Run authorized processing until shutdown"
    )
    args = parser.parse_args(argv)
    try:
        settings = RuntimeSettings(role=role)
        if getattr(args, "run", False):
            token = StopToken()
            with stop_signals(token):
                run_runtime(settings, token)
            return 0
        if args.validate_only:
            validate_resources(settings)
        print(f"{role.value}: validation passed; no processing was started.")
        return 0
    except Exception:
        print(
            "Runtime validation failed; check authorization and target configuration.",
            file=sys.stderr,
        )
        return 2


def dispatcher_main() -> int:
    return role_main(RuntimeRole.DISPATCHER)


def worker_main() -> int:
    return role_main(RuntimeRole.WORKER)


def maintenance_main() -> int:
    return role_main(RuntimeRole.MAINTENANCE)


if __name__ == "__main__":
    outer = argparse.ArgumentParser(
        description="Runtime validation foundation", add_help=False
    )
    outer.add_argument("role", choices=list(RuntimeRole))
    if len(sys.argv) == 1 or sys.argv[1] in {"-h", "--help"}:
        outer.print_help()
        raise SystemExit(0)
    namespace, remainder = outer.parse_known_args()
    raise SystemExit(role_main(RuntimeRole(namespace.role), remainder))
