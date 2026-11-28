"""Small, explicit shutdown primitives; no threads or supervisor are started."""

import math
import re
import signal
import socket
from contextlib import contextmanager
from threading import Event, current_thread, main_thread
from time import monotonic
from typing import Callable, Iterator
from uuid import uuid4

from llm_eval.runtime.config import RuntimeRole


def process_identity(role: RuntimeRole) -> str:
    role = RuntimeRole(role)
    hostname = re.sub(r"[^a-zA-Z0-9_-]", "-", socket.gethostname())[:40] or "host"
    return f"{role.value}-{hostname}-{uuid4().hex}"


class StopToken:
    def __init__(self, *, clock: Callable[[], float] = monotonic) -> None:
        self.clock = clock
        self.requested_at: float | None = None
        self._event = Event()

    @property
    def requested(self) -> bool:
        return self._event.is_set()

    def request(self) -> None:
        if self.requested_at is None:
            self.requested_at = self.clock()
        self._event.set()

    def wait(self, seconds: float) -> bool:
        if (
            isinstance(seconds, bool)
            or not math.isfinite(seconds)
            or not 0 <= seconds <= 30
        ):
            raise ValueError("wait must be finite and between zero and 30 seconds")
        return self._event.wait(seconds)


@contextmanager
def stop_signals(token: StopToken) -> Iterator[None]:
    if current_thread() is not main_thread():
        raise ValueError("signal handlers require the main thread")
    previous = {}

    def stop(signum, frame):
        token.request()

    try:
        for signum in (signal.SIGINT, signal.SIGTERM):
            previous[signum] = signal.getsignal(signum)
            signal.signal(signum, stop)
        yield
    finally:
        for signum, handler in previous.items():
            signal.signal(signum, handler)
