"""Keep a number of processes serving: start them from the loaded application, replace one that dies, stop them together."""

import ctypes
import gc
import os
import signal
import sys
import time
from collections.abc import Callable
from dataclasses import dataclass, field

from multiprocess import Process, get_context  # type: ignore
from multiprocess.connection import wait  # type: ignore

from robyn._runtime import GRACEFUL_SHUTDOWN_TIMEOUT
from robyn.logger import logger

STOP_SIGNALS = (signal.SIGTERM, signal.SIGINT)
# A process that dies sooner than this never came to serve.
FAILED_START_SECONDS = 10.0
# Once every place has failed to start this often in a row, the fault is not one process's, and the supervisor ends.
FAILED_STARTS = 3
FIRST_PAUSE_SECONDS = 0.5
LONGEST_PAUSE_SECONDS = 30.0
_PR_SET_PDEATHSIG = 1


@dataclass
class _Place:
    """One of the processes that should run: the one that does, or the time the next one starts."""

    process: Process | None = None
    started_at: float = 0.0
    due_at: float = 0.0
    failed_starts: int = field(default=0)


def _ending(exit_code: int | None) -> str:
    """Say how a process ended: by a signal, which is how a system out of memory ends one, or with a code of its own."""
    if exit_code is not None and exit_code < 0:
        return f"was killed by {signal.Signals(-exit_code).name}"

    return f"ended with code {exit_code}"


class Supervisor:
    """Runs ``serve`` in ``count`` processes and stays behind to look after them; it never serves itself.

    Every process is a copy of this one, so all of them share the memory of the application it has loaded. Create it in the
    main thread, which alone receives signals.
    """

    def __init__(self, serve: Callable[[], None], count: int) -> None:
        """Take what a process does and how many of them to keep."""
        self._serve = serve
        self._places = [_Place() for _ in range(count)]
        self._stopping = False
        self._handlers = {number: signal.getsignal(number) for number in STOP_SIGNALS}
        self._woken, self._wake = os.pipe()

    def run(self) -> None:
        """Keep the processes running until a signal asks to stop; exit with code 1 when none of them can start."""
        # A full garbage collection writes into every object it looks at, and each write gives a process a copy of its own of
        # that memory. Objects set aside here are never looked at again.
        gc.collect()
        gc.freeze()

        for number in STOP_SIGNALS:
            signal.signal(number, self._ask_to_stop)

        while not self._stopping:
            for place in self._places:
                if place.process is None and place.due_at <= time.monotonic():
                    self._start(place)

            self._wait()

            for place in self._places:
                if place.process is not None and not place.process.is_alive():
                    self._bury(place)

            if all(place.failed_starts >= FAILED_STARTS for place in self._places):
                logger.error("No process could start %s times in a row, giving up.", FAILED_STARTS)

                self._stop()
                sys.exit(1)

        logger.info("Terminating server!!", bold=True)

        self._stop()

    def _ask_to_stop(self, _signal: int, _frame: object) -> None:
        """Note a signal and wake the loop; everything else happens outside the handler."""
        self._stopping = True

        os.write(self._wake, b"\0")

    def _wait(self) -> None:
        """Sleep until a process ends, a signal arrives or the next process is due."""
        due = [place.due_at for place in self._places if place.process is None]
        pause = max(0.0, min(due) - time.monotonic()) if due else None

        wait([self._woken, *(place.process.sentinel for place in self._places if place.process is not None)], pause)

    def _start(self, place: _Place) -> None:
        """Copy this process into a new one that serves."""
        place.process = get_context("fork").Process(target=self._work, args=(os.getpid(),))
        place.started_at = time.monotonic()

        # A signal between the copy and the first lines of the new process would meet the handler of the supervisor there, and
        # be lost. It waits until the process has its own.
        signal.pthread_sigmask(signal.SIG_BLOCK, STOP_SIGNALS)

        try:
            place.process.start()
        finally:
            signal.pthread_sigmask(signal.SIG_UNBLOCK, STOP_SIGNALS)

    def _work(self, supervisor: int) -> None:
        """Become a process that serves: the first thing every copy runs."""
        # Ctrl+C reaches a whole process group. In a group of its own a process is asked to stop once, by its supervisor, and
        # not twice, which an application may take for an order to end at once.
        os.setpgid(0, 0)

        # Nobody would stop a process whose supervisor was killed, and it would hold the port.
        if sys.platform == "linux":
            ctypes.CDLL(None).prctl(_PR_SET_PDEATHSIG, signal.SIGTERM)

        for number, handler in self._handlers.items():
            signal.signal(number, handler)

        signal.pthread_sigmask(signal.SIG_UNBLOCK, STOP_SIGNALS)

        os.close(self._woken)
        os.close(self._wake)

        # The supervisor may have gone before the kernel was told to say so.
        if os.getppid() == supervisor:
            self._serve()

    def _bury(self, place: _Place) -> None:
        """Take a dead process off its place and set the time for the next one, later after every failed start."""
        process = place.process
        assert process is not None

        process.join()
        lived = time.monotonic() - place.started_at

        place.process = None
        place.failed_starts = place.failed_starts + 1 if lived < FAILED_START_SECONDS else 0
        pause = min(FIRST_PAUSE_SECONDS * 2 ** max(0, place.failed_starts - 1), LONGEST_PAUSE_SECONDS)
        place.due_at = time.monotonic() + pause

        if not self._stopping:
            logger.error("Process %s %s after %.0f s. Another one starts in %.1f s.", process.pid, _ending(process.exitcode), lived, pause)

    def _stop(self) -> None:
        """Ask every process to end, and kill those that have not by the end of the shutdown time.

        ``ROBYN_SHUTDOWN_TIMEOUT`` sets the seconds, for an application that finishes long work first. It is read here, since
        the application may set it while it loads.
        """
        running = [place.process for place in self._places if place.process is not None]
        timeout = float(os.getenv("ROBYN_SHUTDOWN_TIMEOUT", GRACEFUL_SHUTDOWN_TIMEOUT))

        for process in running:
            process.terminate()

        deadline = time.monotonic() + timeout

        for process in running:
            process.join(timeout=max(deadline - time.monotonic(), 0))

            if process.is_alive():
                logger.warn("Process %s did not exit gracefully, force killing it.", process.pid)

                process.kill()
                process.join()
