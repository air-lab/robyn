"""How many processes fit into what this one may use of the machine.

A container limits its processor time and memory through cgroups, which ``os.cpu_count`` knows nothing of: inside a
container of two processors it still names every core of the host.
"""

import math
import os
from pathlib import Path
from typing import NamedTuple

CGROUP = Path("/sys/fs/cgroup")
# Where nobody has set any limit, nothing tells how much of a large machine is meant for this application. Every process also
# holds connections of its own, so more than this many are started only when a limit or a number asks for them.
UNLIMITED_PROCESSES = 8


class ProcessChoice(NamedTuple):
    """The number of processes and what it follows from, in words for the log."""

    count: int
    reason: str


def _cgroup_values(name: str) -> list[str]:
    """Read one cgroup file; an empty list where there is none, as on the host itself and outside Linux."""
    try:
        return (CGROUP / name).read_text().split()
    except OSError:
        return []


def cpu_quota() -> float | None:
    """The processors this container may use at once, or None without a quota."""
    values = _cgroup_values("cpu.max")

    if len(values) != 2 or values[0] == "max":
        return None

    return int(values[0]) / int(values[1])


def memory_limit() -> int | None:
    """The bytes this container may hold, or None without a limit."""
    values = _cgroup_values("memory.max")

    return int(values[0]) if values and values[0] != "max" else None


def resident_memory() -> int:
    """The bytes this process holds now, or 0 where the system does not tell."""
    try:
        return int(Path("/proc/self/statm").read_text().split()[1]) * os.sysconf("SC_PAGE_SIZE")
    except OSError:
        return 0


def choose_processes() -> ProcessChoice:
    """Take a process for every processor this one may use, as long as the memory holds them all.

    Python runs on one processor per process, so fewer would leave some idle. A process shares the memory of the loaded
    application at first and may, in the end, hold as much again of its own; the choice counts with that. Call it after
    the application has been loaded.
    """
    cores = len(os.sched_getaffinity(0)) if hasattr(os, "sched_getaffinity") else os.cpu_count() or 1
    quota = cpu_quota()
    limit = memory_limit()

    if quota is not None:
        # Part of a processor is still used only by a process of its own.
        count, reason = min(cores, math.ceil(quota)), f"a CPU limit of {quota:g}"
    elif limit is not None:
        count, reason = cores, f"{cores} cores"
    else:
        count, reason = min(cores, UNLIMITED_PROCESSES), f"{cores} cores and no limit"

    size = resident_memory()

    if size and limit is not None and limit // size < count:
        count = max(1, limit // size)
        reason = f"a memory limit of {limit >> 20} MiB at up to {size >> 20} MiB each"

    return ProcessChoice(count, reason)
