"""How many processes ``--processes auto`` takes, under the limits a container can have."""

import pytest

from robyn import resources

MIB = 1 << 20


@pytest.fixture
def machine(monkeypatch, tmp_path):
    """Describe a machine and the limits of the container on it; the application is as large as Airley's."""

    def describe(*, cores: int, cpu: str | None = None, memory: str | None = None, application: int = 420 * MIB):
        for name, value in (("cpu.max", cpu), ("memory.max", memory)):
            if value is not None:
                (tmp_path / name).write_text(value + "\n")

        monkeypatch.setattr(resources, "CGROUP", tmp_path)
        monkeypatch.setattr(resources.os, "sched_getaffinity", lambda _pid: set(range(cores)), raising=False)
        monkeypatch.setattr(resources, "resident_memory", lambda: application)

    return describe


@pytest.mark.parametrize(
    ("cpu", "expected"),
    [("200000 100000", 2), ("150000 100000", 2), ("50000 100000", 1), ("1600000 100000", 16), ("9900000 100000", 48)],
)
def test_a_cpu_limit_decides_the_number(machine, cpu, expected):
    machine(cores=48, cpu=cpu)

    assert resources.choose_processes().count == expected


@pytest.mark.parametrize(("cores", "expected"), [(1, 1), (4, 4), (48, resources.UNLIMITED_PROCESSES)])
@pytest.mark.parametrize("cpu", [None, "max 100000"])
def test_a_machine_without_a_limit_is_shared_with_others(machine, cores, expected, cpu):
    machine(cores=cores, cpu=cpu)

    assert resources.choose_processes().count == expected


@pytest.mark.parametrize(("cores", "memory", "expected"), [(4, 2048, 4), (16, 8192, 16), (16, 2048, 4)])
def test_a_memory_limit_alone_leaves_every_core_to_the_application(machine, cores, memory, expected):
    machine(cores=cores, memory=str(memory * MIB))

    assert resources.choose_processes().count == expected


@pytest.mark.parametrize(("memory", "expected"), [(2048, 4), (1024, 2), (512, 1), (256, 1), (8192, 8)])
def test_no_more_processes_than_the_memory_holds_at_their_largest(machine, memory, expected):
    machine(cores=48, cpu="800000 100000", memory=str(memory * MIB))

    choice = resources.choose_processes()

    assert choice.count == expected
    assert ("memory" in choice.reason) is (expected < 8)
