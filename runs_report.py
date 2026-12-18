"""`barogram runs`: report scheduled-run timings from the metrics JSONL files.

Reads only metrics-*.jsonl (see metrics.py); never opens barogram.db. Skipped launchd
triggers are inferred by comparing the schedule in the launchd plist with the runs that
actually started.
"""

import datetime
import json
import os
import plistlib
import statistics
import time
from pathlib import Path

import metrics

PLIST = Path.home() / "Library" / "LaunchAgents" / "com.thornlog.barogram.plist"
STEP_ORDER = ["score", "tune", "forecast", "dashboard", "prune"]
SLOT_GRACE_SEC = 600  # a run starting within this long after a slot counts as that slot's run


def load_events(log_dir: Path, since: float) -> list[dict]:
    events = []
    first_day = datetime.date.fromtimestamp(since) - datetime.timedelta(days=1)
    for path in sorted(Path(log_dir).glob("metrics-*.jsonl")):
        try:
            day = datetime.date.fromisoformat(path.stem.removeprefix("metrics-"))
        except ValueError:
            continue
        if day < first_day:
            continue
        for line in path.read_text(errors="replace").splitlines():
            try:
                ev = json.loads(line)
            except ValueError:
                continue
            if isinstance(ev, dict) and ev.get("t", 0) >= since:
                events.append(ev)
    events.sort(key=lambda e: e["t"])
    return events


def _pid_alive(pid) -> bool:
    try:
        os.kill(int(pid), 0)
    except (OSError, TypeError, ValueError):
        return False
    return True


def build_runs(events: list[dict], now: float) -> list[dict]:
    by_run: dict[str, list[dict]] = {}
    for ev in events:
        by_run.setdefault(ev["run"], []).append(ev)

    runs = []
    for rid, evs in by_run.items():
        run = {"id": rid, "manual": rid.startswith("manual-"), "steps": {}, "spans": [],
               "models": [], "queries": [], "start": None, "end": None, "rc": None,
               "pid": None, "boot_time": None}
        for ev in evs:
            kind = ev["ev"]
            if kind == "run_start":
                run.update(start=ev["t"], pid=ev.get("pid"), boot_time=ev.get("boot_time"))
            elif kind == "run_end":
                run.update(end=ev["t"], rc=ev.get("rc"))
            elif kind == "step":
                run["steps"].setdefault(ev["step"], {}).update(t0=ev["t0"], t1=ev["t1"], rc=ev["rc"])
            elif kind == "py_start":
                run["steps"].setdefault(ev["step"], {})["py_start"] = ev
            elif kind == "py_end":
                run["steps"].setdefault(ev["step"], {})["py_end"] = ev
            elif kind == "span":
                run["spans"].append(ev)
            elif kind == "model":
                run["models"].append(ev)
            elif kind == "query":
                run["queries"].append(ev)
        if not run["steps"] and not any(e["ev"] == "run_start" for e in evs):
            continue  # stray span/model events with no step or run bookends
        _finish_run(run, now)
        runs.append(run)
    runs.sort(key=lambda r: r["start"] or 0)
    return runs


def _finish_run(run: dict, now: float) -> None:
    for name, st in run["steps"].items():
        ps, pe = st.get("py_start"), st.get("py_end")
        if "t0" not in st and ps:
            st["t0"] = ps["t"]
        if "t1" not in st and pe:
            st["t1"] = pe["t"]
            st["rc"] = pe.get("rc")
        st["secs"] = st["t1"] - st["t0"] if "t0" in st and "t1" in st else None
        st["io_frac"] = _io_frac(pe)
        st["startup"] = ps["t"] - st["t0"] if ps and "t0" in st else None
    starts = [s["t0"] for s in run["steps"].values() if "t0" in s]
    if run["start"] is None and starts:
        run["start"] = min(starts)
    if run["start"] is None:
        run["start"] = min((e["t"] for e in run["spans"] + run["models"]), default=None)
    if run["end"] is None and not _has_open_steps(run) and run["manual"]:
        ends = [s["t1"] for s in run["steps"].values() if "t1" in s]
        run["end"] = max(ends) if ends else None
        run["rc"] = next((s["rc"] for s in run["steps"].values() if s.get("rc")), 0)
    if run["end"] is not None:
        run["status"] = "ok" if run["rc"] == 0 else "failed"
        run["secs"] = run["end"] - run["start"]
    else:
        alive = run["pid"] is not None and _pid_alive(run["pid"])
        run["status"] = "running" if alive or _recent(run, now) else "died"
        run["secs"] = now - run["start"] if run["start"] else None
    io_wall = sum(s["py_end"]["wall"] for s in run["steps"].values() if s.get("py_end"))
    io_wait = sum(s["py_end"]["wall"] * s["io_frac"] for s in run["steps"].values()
                  if s.get("py_end") and s["io_frac"] is not None)
    run["io_frac"] = io_wait / io_wall if io_wall else None


def _has_open_steps(run: dict) -> bool:
    return any(s.get("py_start") and not s.get("py_end") for s in run["steps"].values())


def _recent(run: dict, now: float) -> bool:
    last = max([s.get("t1") or s.get("t0") or 0 for s in run["steps"].values()] + [run["start"] or 0])
    return now - last < 120 and run["manual"]


def _io_frac(py_end: dict | None) -> float | None:
    if not py_end or not py_end.get("wall"):
        return None
    ru = py_end.get("rusage") or {}
    cpu = ru.get("utime", 0) + ru.get("stime", 0)
    return max(0.0, min(1.0, 1 - cpu / py_end["wall"]))


def schedule_slots(plist_path: Path, start: float, end: float) -> list[float]:
    """Expand the plist's daily StartCalendarInterval entries into epoch slots in [start, end]."""
    try:
        with open(plist_path, "rb") as f:
            entries = plistlib.load(f).get("StartCalendarInterval") or []
    except (OSError, plistlib.InvalidFileException, ValueError):
        return []
    if isinstance(entries, dict):
        entries = [entries]
    slots = []
    day = datetime.date.fromtimestamp(start)
    last = datetime.date.fromtimestamp(end)
    while day <= last:
        for e in entries:
            if "Weekday" in e and e["Weekday"] % 7 != (day.weekday() + 1) % 7:
                continue
            dt = datetime.datetime(day.year, day.month, day.day, e.get("Hour", 0), e.get("Minute", 0))
            ts = dt.timestamp()
            if start <= ts <= end:
                slots.append(ts)
        day += datetime.timedelta(days=1)
    return sorted(slots)


def classify_slots(runs: list[dict], slots: list[float], now: float) -> list[dict]:
    scheduled = [r for r in runs if not r["manual"] and r["start"] is not None]
    out = []
    for slot in slots:
        match = next((r for r in scheduled if slot - 5 <= r["start"] <= slot + SLOT_GRACE_SEC), None)
        if match:
            out.append({"slot": slot, "state": "ran", "run": match["id"], "late": match["start"] - slot})
            continue
        blocker = next((r for r in scheduled
                        if r["start"] < slot < (r["end"] if r["end"] is not None else now)), None)
        if blocker:
            out.append({"slot": slot, "state": "skipped_overlap", "run": blocker["id"]})
        else:
            out.append({"slot": slot, "state": "missed", "run": None})
    return out


def _dur(secs) -> str:
    if secs is None:
        return "-"
    if secs < 90:
        return f"{secs:.0f}s"
    if secs < 5400:
        return f"{secs / 60:.0f}m"
    return f"{secs / 3600:.1f}h"


def _hhmm(ts) -> str:
    return time.strftime("%m-%d %H:%M:%S", time.localtime(ts)) if ts else "-"


def _pct(frac) -> str:
    return "-" if frac is None else f"{frac * 100:.0f}%"


def _step_cell(run: dict, name: str) -> str:
    st = run["steps"].get(name)
    if not st or "t0" not in st:
        return "-"
    if st.get("secs") is None:
        return f">{_dur(max(0, time.time() - st['t0']))}*"
    flag = "!" if st.get("rc") else ""
    return _dur(st["secs"]) + flag


def render_table(runs: list[dict], slots: list[dict]) -> str:
    cols = ["run", "start", "late", "dur", "status"] + STEP_ORDER + ["io"]
    slot_by_run = {s["run"]: s for s in slots if s["run"] and s["state"] == "ran"}
    rows = []
    for r in runs:
        late = slot_by_run.get(r["id"], {}).get("late")
        dur = _dur(r["secs"]) + ("*" if r["status"] in ("running", "died") else "")
        rows.append([r["id"], _hhmm(r["start"]), "-" if late is None else f"+{late:.0f}s", dur,
                     r["status"]] + [_step_cell(r, s) for s in STEP_ORDER] + [_pct(r["io_frac"])])
    widths = [max(len(c), *(len(row[i]) for row in rows)) if rows else len(c) for i, c in enumerate(cols)]
    lines = ["  ".join(c.ljust(w) for c, w in zip(cols, widths))]
    lines += ["  ".join(v.ljust(w) for v, w in zip(row, widths)) for row in rows]

    problems = [s for s in slots if s["state"] != "ran"]
    if problems:
        lines.append("")
    for s in problems:
        when = time.strftime("%m-%d %H:%M", time.localtime(s["slot"]))
        if s["state"] == "skipped_overlap":
            lines.append(f"skipped {when}: previous run {s['run']} still going")
        else:
            lines.append(f"missed  {when}: no run, nothing overlapping (asleep, off or launchd fault)")

    done = [r["secs"] for r in runs if r["status"] in ("ok", "failed") and r["secs"] is not None and not r["manual"]]
    counts = {k: sum(1 for s in slots if s["state"] == k) for k in ("ran", "skipped_overlap", "missed")}
    lines.append("")
    lines.append(f"slots {len(slots)}: ran {counts['ran']}, skipped-overlap {counts['skipped_overlap']}, "
                 f"missed {counts['missed']}")
    if done:
        p95 = sorted(done)[min(len(done) - 1, int(len(done) * 0.95))]
        lines.append(f"finished runs {len(done)}: median {_dur(statistics.median(done))}, p95 {_dur(p95)}, "
                     f"max {_dur(max(done))}")
    lines.append("* = unfinished, ! = step exited non-zero, io = share of wall time not spent on CPU")
    return "\n".join(lines)


def _machine_line(m0: dict | None, m1: dict | None, ru: dict | None) -> str:
    """Whole-machine disk traffic and swap across a step, plus the busiest process at its end."""
    parts = []
    if m0 and m1 and "disk_mb" in m0 and "disk_mb" in m1:
        parts.append(f"machine disk {m1['disk_mb'] - m0['disk_mb']:.0f}MB")
    if m1 and m1.get("swap_used"):
        parts.append(f"swap {m1['swap_used']}")
    if ru and ru.get("inblock") is not None:
        parts.append(f"self inblock {ru['inblock']} majflt {ru.get('majflt')}")
    top = ((m1 or {}).get("top") or [])
    others = [t for t in top if t.get("p") not in ("python", "uv")][:2]
    if others:
        parts.append("top: " + ", ".join(f"{t['p']} {t['cpu']:.0f}%" for t in others))
    return ", ".join(parts)


def render_detail(run: dict) -> str:
    out = [f"run {run['id']}  {_hhmm(run['start'])}  {run['status']}  total {_dur(run['secs'])}"]
    out.append("")
    out.append("step       start     dur    rc  cpu    io    startup  load1  counts")
    for name in STEP_ORDER + sorted(set(run["steps"]) - set(STEP_ORDER)):
        st = run["steps"].get(name)
        if not st:
            continue
        pe, ps = st.get("py_end") or {}, st.get("py_start") or {}
        ru = pe.get("rusage") or {}
        cpu = ru.get("utime", 0) + ru.get("stime", 0)
        load = (ps.get("loadavg") or [None])[0]
        out.append(
            f"{name:<10} {time.strftime('%H:%M:%S', time.localtime(st['t0'])) if st.get('t0') else '-':<9} "
            f"{_dur(st.get('secs')):<6} {str(st.get('rc', '?')):<3} {_dur(cpu) if pe else '-':<6} "
            f"{_pct(st.get('io_frac')):<5} {_dur(st.get('startup')):<8} "
            f"{load if load is not None else '-'!s:<6} "
            f"{json.dumps(pe.get('counts') or {}, separators=(',', ':'))}"
        )
        if pe.get("sizes"):
            out.append("           db: " + ", ".join(f"{k} {v / 1e9:.2f}GB" for k, v in pe["sizes"].items() if v))
        machine = _machine_line(ps.get("machine"), pe.get("machine"), pe.get("rusage"))
        if machine:
            out.append("           " + machine)
        tally = pe.get("db_tally")
        if tally:
            out.append("           db calls: " + ", ".join(
                f"{t['fn']} {t['calls']}x {t['secs']}s" for t in tally[:6]))
    if run["spans"]:
        out += ["", "spans"]
        out += [f"  {s['step']}/{s['name']}: {_dur(s['secs'])}" for s in run["spans"]]
    if run["models"]:
        out += ["", "models (slowest first)  secs  rows  history  status"]
        for m in sorted(run["models"], key=lambda m: -m["secs"]):
            hist = "-" if m.get("hist_secs") is None else f"{m['hist_secs']:.1f}s"
            out.append(f"  {m['name']:<30} {m['secs']:>7.1f}s {m['rows']:>5}  {hist:>7}  {m['status']}")
    if run["queries"]:
        out += ["", "slow queries (>= 1s)"]
        for q in sorted(run["queries"], key=lambda q: -q["secs"]):
            rows = "" if q.get("rows") is None else f"  {q['rows']} rows"
            args = "" if not q.get("args") else f"  args {q['args']}"
            out.append(f"  {q['fn']}: {q['secs']:.1f}s{rows}{args}")
    return "\n".join(out)


def cmd_runs(args) -> None:
    now = time.time()
    since = now - args.days * 86400
    events = load_events(metrics.log_dir(), since)
    runs = build_runs(events, now)
    if args.run:
        match = [r for r in runs if r["id"].startswith(args.run)]
        if not match:
            print(f"no run matching {args.run!r} in the last {args.days} days")
            return
        if args.format == "json":
            print(json.dumps(match[0], indent=2, default=str))
        else:
            print(render_detail(match[0]))
        return
    first = min((r["start"] for r in runs if r["start"]), default=now)
    slots = classify_slots(runs, schedule_slots(PLIST, max(since, first - 60), now), now)
    if args.format == "json":
        print(json.dumps({"runs": runs, "slots": slots}, indent=2, default=str))
    else:
        print(render_table(runs, slots) if runs else "no runs recorded yet")
