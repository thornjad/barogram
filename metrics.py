"""Run metrics: append-only JSONL events, one file per day.

Failure-isolated by design: every public function swallows its own errors, writes are a
single O_APPEND write (no locks, no sqlite), and nothing here touches barogram.db.
Set BAROGRAM_METRICS=0 to turn it all off.

Events share `t` (epoch) and `run` (BAROGRAM_RUN_ID from the barogram-run wrapper, or a
generated id for manual runs). Python emits py_start/py_end per command plus span, model
and query events; the bash wrapper emits run_start, step and run_end (see
scripts/barogram-run).
"""

import contextlib
import functools
import json
import os
import resource
import subprocess
import sys
import time
from pathlib import Path

RETENTION_DAYS = 30
SLOW_QUERY_SECS = 1.0

_state = {"step": None, "counts": {}, "t0": None, "tally": {}}


def log_dir() -> Path:
    return Path(os.environ.get("BAROGRAM_LOG_DIR") or Path.home() / "Library" / "Logs" / "barogram")


def enabled() -> bool:
    return os.environ.get("BAROGRAM_METRICS", "1") != "0"


def run_id() -> str:
    rid = os.environ.get("BAROGRAM_RUN_ID")
    if not rid:
        rid = time.strftime("manual-%Y%m%dT%H%M%S") + f"-{os.getpid()}"
        os.environ["BAROGRAM_RUN_ID"] = rid
    return rid


def _safe(fn):
    @functools.wraps(fn)
    def wrapper(*args, **kwargs):
        try:
            return fn(*args, **kwargs)
        except Exception:
            return None

    return wrapper


@_safe
def emit(ev: str, **fields) -> None:
    if not enabled():
        return
    now = time.time()
    rec = {"t": round(now, 3), "run": run_id(), "ev": ev, **fields}
    line = (json.dumps(rec, separators=(",", ":"), default=str) + "\n").encode()
    d = log_dir()
    d.mkdir(parents=True, exist_ok=True)
    path = d / f"metrics-{time.strftime('%Y-%m-%d', time.localtime(now))}.jsonl"
    fd = os.open(path, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o644)
    try:
        os.write(fd, line)
    finally:
        os.close(fd)


@contextlib.contextmanager
def span(name: str):
    """Time a phase of the current step; emits one span event."""
    t0 = time.perf_counter()
    try:
        yield
    finally:
        emit("span", step=_state["step"], name=name, secs=round(time.perf_counter() - t0, 3))


@_safe
def model(name: str, secs: float, rows: int, status: str = "ok", hist_secs: float | None = None) -> None:
    emit("model", step=_state["step"], name=name, secs=round(secs, 3), rows=rows,
         status=status, hist_secs=None if hist_secs is None else round(hist_secs, 3))


@_safe
def count(**kv) -> None:
    """Attach row counts and other numbers to the current step's py_end event."""
    _state["counts"].update(kv)


def instrument_module(mod, threshold: float = SLOW_QUERY_SECS) -> None:
    """Wrap a module's public functions so calls over `threshold` seconds emit a query event."""
    try:
        for name, fn in list(vars(mod).items()):
            if name.startswith("_") or not callable(fn) or getattr(fn, "__module__", None) != mod.__name__:
                continue
            setattr(mod, name, _timed(fn, name, threshold))
    except Exception:
        pass


def _timed(fn, name, threshold):
    @functools.wraps(fn)
    def wrapper(*args, **kwargs):
        t0 = time.perf_counter()
        result = None
        try:
            result = fn(*args, **kwargs)
            return result
        finally:
            secs = time.perf_counter() - t0
            _tally(name, secs)
            if secs >= threshold:
                emit("query", step=_state["step"], fn=name, secs=round(secs, 3),
                     rows=_row_count(result), args=_scalar_args(args[1:], kwargs))

    return wrapper


def _tally(name: str, secs: float) -> None:
    try:
        t = _state["tally"].setdefault(name, [0, 0.0])
        t[0] += 1
        t[1] += secs
    except Exception:
        pass


def db_tally(top: int = 12) -> list:
    """Every instrumented call's total time by function, so many sub-threshold calls still show."""
    rows = sorted(_state["tally"].items(), key=lambda kv: -kv[1][1])[:top]
    return [{"fn": n, "calls": c, "secs": round(t, 2)} for n, (c, t) in rows]


def _row_count(result) -> int | None:
    try:
        return len(result)
    except TypeError:
        return None


def _scalar_args(args, kwargs) -> list:
    """Numeric and short string arguments only, so a slow query shows which model/member/window."""
    vals = list(args) + list(kwargs.values())
    return [v for v in vals if isinstance(v, (int, float, str)) and not isinstance(v, bool)][:6]


def _run_cmd(argv: list[str]) -> str:
    return subprocess.run(argv, capture_output=True, text=True, timeout=2).stdout


@_safe
def machine_snapshot() -> dict:
    """What else the machine is doing: swap, cumulative disk traffic, and the busiest processes.

    iostat's totals are cumulative since boot, so the py_end value minus the py_start value is
    the whole machine's disk traffic during the step, not just barogram's.
    """
    snap: dict = {}
    swap = _run_cmd(["sysctl", "-n", "vm.swapusage"]).split()
    if "used" in swap:
        snap["swap_used"] = swap[swap.index("used") + 2]
    io = _run_cmd(["iostat", "-Id"]).strip().splitlines()
    if len(io) >= 3:
        cols = io[-1].split()
        snap["disk_mb"] = float(cols[-1])
        snap["disk_xfrs"] = int(cols[-2])
    ps = _run_cmd(["ps", "-Ao", "pcpu,rss,comm", "-r"]).strip().splitlines()[1:6]
    top = []
    for line in ps:
        pcpu, rss, comm = line.split(None, 2)
        top.append({"cpu": float(pcpu), "rss_mb": round(int(rss) / 1024), "p": Path(comm).name[:40]})
    snap["top"] = top
    return snap


def _rusage() -> dict:
    s = resource.getrusage(resource.RUSAGE_SELF)
    c = resource.getrusage(resource.RUSAGE_CHILDREN)
    return {
        "utime": round(s.ru_utime + c.ru_utime, 3),
        "stime": round(s.ru_stime + c.ru_stime, 3),
        "majflt": s.ru_majflt + c.ru_majflt,
        "minflt": s.ru_minflt + c.ru_minflt,
        "inblock": s.ru_inblock + c.ru_inblock,
        "oublock": s.ru_oublock + c.ru_oublock,
    }


def _file_size(path) -> int | None:
    try:
        return os.stat(path).st_size
    except OSError:
        return None


@contextlib.contextmanager
def session(command: str, db_paths=()):
    """Wrap one barogram command: py_start, then py_end with wall, rusage, counts, db sizes."""
    status = _begin(command) or {"rc": 0, "command": command}
    try:
        yield
    except SystemExit as e:
        status["rc"] = e.code if isinstance(e.code, int) else (0 if e.code is None else 1)
        raise
    except BaseException:
        status["rc"] = 1
        raise
    finally:
        _finish(status, db_paths)


@_safe
def _begin(command: str) -> dict:
    _state.update(step=command, counts={}, t0=time.perf_counter(), tally={})
    emit("py_start", step=command, pid=os.getpid(), loadavg=[round(x, 2) for x in os.getloadavg()],
         machine=machine_snapshot())
    return {"rc": 0, "command": command}


@_safe
def _finish(status: dict, db_paths) -> None:
    wall = time.perf_counter() - (_state["t0"] or time.perf_counter())
    sizes = {}
    for p in db_paths:
        sizes[Path(p).name] = _file_size(p)
        wal = _file_size(f"{p}-wal")
        if wal is not None:
            sizes[Path(p).name + "-wal"] = wal
    emit("py_end", step=status["command"], rc=status["rc"], wall=round(wall, 3),
         rusage=_rusage(), counts=_state["counts"], db_tally=db_tally(), sizes=sizes, machine=machine_snapshot())


class _TimestampedStream:
    """Text stream wrapper that prefixes each line with a local timestamp and flushes per line."""

    def __init__(self, inner):
        self._inner = inner
        self._at_line_start = True

    def write(self, s):
        if not s:
            return 0
        out = []
        for part in s.splitlines(keepends=True):
            if self._at_line_start:
                out.append(time.strftime("%Y-%m-%d %H:%M:%S %Z "))
            out.append(part)
            self._at_line_start = part.endswith("\n")
        self._inner.write("".join(out))
        if "\n" in s:
            self._inner.flush()
        return len(s)

    def __getattr__(self, name):
        return getattr(self._inner, name)


@_safe
def install_log_timestamps(force: bool = False) -> None:
    """Timestamp stdout/stderr lines when they are not a terminal (launchd log files)."""
    for name in ("stdout", "stderr"):
        stream = getattr(sys, name)
        if force or not stream.isatty():
            setattr(sys, name, _TimestampedStream(stream))
