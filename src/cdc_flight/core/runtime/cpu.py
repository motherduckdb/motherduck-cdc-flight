"""A run's CPU, for its `@flight-log timing` lines (log-only; dev-docs/performance.md): the process's
CPU and garbage collections, and the cgroup's CPU quota and throttling. Reads only local counters
and never raises. Ingest, apply and backfill print a `run` line from them at the end of a run."""

import gc
import os
from time import perf_counter

from cdc_flight.core.runtime import flightlog


def cpu_counters():
    """Process CPU, garbage collections and the cgroup's CPU quota and throttling, for
    the run's timing line (log-only). Reads only local counters; never raises."""
    out = {}
    try:
        times = os.times()
        out["cpu_s"] = times.user + times.system
    except Exception:
        pass
    try:
        stats = gc.get_stats()
        out["gc"] = sum(s["collections"] for s in stats)
        out["gc2"] = stats[-1]["collections"]
    except Exception:
        pass
    # cgroup v2 first, then v1 (whose throttled_time is in nanoseconds).
    for path in ("/sys/fs/cgroup/cpu.stat", "/sys/fs/cgroup/cpu/cpu.stat"):
        try:
            with open(path) as f:
                rows = f.read().splitlines()
        except Exception:
            continue
        for row in rows:
            name, _, value = row.partition(" ")
            if not value.strip().isdigit():
                continue
            if name in ("nr_periods", "nr_throttled", "throttled_usec", "usage_usec"):
                out[name] = int(value)
            elif name == "throttled_time":
                out["throttled_usec"] = int(value) // 1000
        break
    return out


def cpu_quota():
    """The cgroup v2 CPU quota in CPUs (None if unlimited or unreadable)."""
    try:
        with open("/sys/fs/cgroup/cpu.max") as f:
            quota, period = f.read().split()[:2]
        return None if quota == "max" else round(int(quota) / int(period), 2)
    except Exception:
        return None


def run_clock():
    """A run's start, for run_timing: (wall clock, counters). Never raises: unreadable counters
    give no deltas."""
    try:
        return perf_counter(), cpu_counters()
    except Exception:
        return perf_counter(), {}


def run_timing(clock, **fields):
    """The run's `@flight-log timing run` line: `wall`, `fields` (counts), the cgroup CPU quota
    (`quota`, in CPUs), `cpus` (what the process sees) and this run's counter deltas. Never
    raises."""
    try:
        wall, before = clock
        after = cpu_counters()
        flightlog.timing(
            "run",
            wall=perf_counter() - wall,
            **fields,
            quota=cpu_quota(),
            cpus=len(os.sched_getaffinity(0)),
            **{k: after[k] - before[k] for k in after if k in before},
        )
    except Exception:
        pass
