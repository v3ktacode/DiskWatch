#!/usr/bin/env python3
"""
DiskWatch - which processes write to the disk, biggest first.

    python diskwatch.py

Needs psutil (pip install psutil). Keys are listed in the in-app help (h).
"""

from __future__ import annotations

import argparse
import csv
import json
import os
import platform
import re
import shutil
import sys
import threading
import time
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime

try:
    import psutil
except ImportError:
    sys.stderr.write(
        "\nDiskWatch needs the 'psutil' package.\n"
        "Install it with:\n\n"
        "    pip install psutil\n\n"
        "or:\n\n"
        "    pip install -r requirements.txt\n\n"
    )
    raise SystemExit(2)

__version__ = "1.0.1"

SPARK_CHARS = " ▁▂▃▄▅▆▇█"


def human_bytes(num: float) -> str:
    sign = "-" if num < 0 else ""
    num = abs(float(num))
    for unit in ("B", "KiB", "MiB", "GiB", "TiB", "PiB"):
        if num < 1024.0 or unit == "PiB":
            if unit == "B":
                return f"{sign}{num:.0f} {unit}"
            return f"{sign}{num:.1f} {unit}"
        num /= 1024.0
    return f"{sign}{num:.1f} PiB"


def human_rate(num: float) -> str:
    return human_bytes(num) + "/s"


def human_count(num: float) -> str:
    if num >= 1_000_000:
        return f"{num / 1_000_000:.1f}M"
    if num >= 1_000:
        return f"{num / 1_000:.1f}k"
    return f"{num:.0f}"


def sparkline(values, width: int = 40) -> str:
    if not values:
        return ""
    data = list(values)[-width:]
    peak = max(data) if data else 0
    if peak <= 0:
        return SPARK_CHARS[1] * len(data)
    out = []
    for v in data:
        idx = int(round((v / peak) * (len(SPARK_CHARS) - 1)))
        out.append(SPARK_CHARS[max(1, idx)])
    return "".join(out)


def truncate(text: str, width: int) -> str:
    text = str(text).replace("\n", " ").replace("\r", " ")
    if width <= 0:
        return ""
    if len(text) <= width:
        return text
    if width <= 3:
        return text[:width]
    return text[: width - 1] + "…"


def wrap(text: str, width: int):
    if width <= 4:
        return [truncate(text, width)]
    lines, current = [], ""
    for word in str(text).split():
        if len(word) > width:
            if current:
                lines.append(current)
                current = ""
            while len(word) > width:
                lines.append(word[:width])
                word = word[width:]
            current = word
            continue
        candidate = f"{current} {word}".strip()
        if len(candidate) <= width:
            current = candidate
        else:
            lines.append(current)
            current = word
    if current or not lines:
        lines.append(current)
    return lines


class C:
    enabled = True
    RESET = "\033[0m"
    BOLD = "\033[1m"
    DIM = "\033[2m"
    RED = "\033[31m"
    GREEN = "\033[32m"
    YELLOW = "\033[33m"
    BLUE = "\033[34m"
    MAGENTA = "\033[35m"
    CYAN = "\033[36m"
    WHITE = "\033[37m"
    BG_BLUE = "\033[44m"
    BG_RED = "\033[41m"

    @classmethod
    def paint(cls, text: str, *codes: str) -> str:
        if not cls.enabled or not codes:
            return text
        return "".join(codes) + text + cls.RESET


ANSI_RE = re.compile(r"\x1b\[[0-9;?]*[ -/]*[@-~]")


def visible_len(text: str) -> int:
    """Visible length (ANSI codes excluded)."""
    return len(ANSI_RE.sub("", str(text)))


def truncate_ansi(text: str, max_width: int) -> str:
    """Truncate to a given visible width."""
    text = str(text)
    if max_width <= 0:
        return ""
    if visible_len(text) <= max_width:
        return text
    out, count = [], 0
    for token in re.split(r"(\x1b\[[0-9;?]*[ -/]*[@-~])", text):
        if not token:
            continue
        if token.startswith("\x1b"):
            out.append(token)
            continue
        for ch in token:
            if count >= max_width:
                break
            out.append(ch)
            count += 1
        if count >= max_width:
            break
    return "".join(out) + (C.RESET if C.enabled else "")


def pad_ansi(text: str, width: int) -> str:
    """Pad to exactly `width` visible chars, so nothing of the old frame shows through."""
    text = truncate_ansi(text, width)
    missing = width - visible_len(text)
    if missing > 0:
        text += (C.RESET if C.enabled else "") + " " * missing
    return text


@dataclass
class ProcStat:
    pid: int
    create_time: float
    name: str = "?"
    username: str = ""
    exe: str = ""
    cmdline: str = ""
    status: str = ""
    read_bytes: int = 0
    write_bytes: int = 0
    read_count: int = 0
    write_count: int = 0
    last_seen: float = 0.0
    details_loaded: bool = False
    read_rate: float = 0.0
    write_rate: float = 0.0
    write_ops_rate: float = 0.0
    session_read: int = 0
    session_write: int = 0

    @property
    def key(self):
        return (self.pid, self.create_time)


@dataclass
class Row:
    key: str
    pid_label: str
    name: str
    username: str
    exe: str
    pids: list = field(default_factory=list)
    members: list = field(default_factory=list)
    read_rate: float = 0.0
    write_rate: float = 0.0
    write_ops_rate: float = 0.0
    session_read: int = 0
    session_write: int = 0


SORT_MODES = [
    ("write_rate", "Write rate ↓"),
    ("session_write", "Total written (session) ↓"),
    ("read_rate", "Read rate ↓"),
    ("session_read", "Total read (session) ↓"),
    ("write_ops", "Write ops/s ↓"),
    ("name", "Name A→Z"),
]


class DiskMonitor:
    def __init__(self):
        self.lock = threading.RLock()
        self.procs: dict = {}  # (pid, create_time) -> ProcStat
        self.started_at = time.monotonic()
        self.started_wall = datetime.now()
        self.sample_count = 0
        self.sys_last = None
        self.sys_read_rate = 0.0
        self.sys_write_rate = 0.0
        self.sys_session_read = 0
        self.sys_session_write = 0
        self.known_exited_writes = 0

    def reset_session(self):
        with self.lock:
            self._reset_session_locked()

    def _reset_session_locked(self):
        for p in self.procs.values():
            p.session_read = 0
            p.session_write = 0
        self.sys_session_read = 0
        self.sys_session_write = 0
        self.known_exited_writes = 0
        self.started_at = time.monotonic()
        self.started_wall = datetime.now()

    def _update_system(self, now: float):
        try:
            counters = psutil.disk_io_counters(perdisk=False)
        except Exception:
            counters = None
        if counters is None:
            return
        if self.sys_last is not None:
            last_t, last = self.sys_last
            dt = max(now - last_t, 1e-6)
            dw = counters.write_bytes - last.write_bytes
            dr = counters.read_bytes - last.read_bytes
            if dw >= 0:
                self.sys_write_rate = dw / dt
                self.sys_session_write += dw
            if dr >= 0:
                self.sys_read_rate = dr / dt
                self.sys_session_read += dr
        self.sys_last = (now, counters)

    def update(self):
        with self.lock:
            self._update_locked()

    def _update_locked(self):
        now = time.monotonic()
        self._update_system(now)
        seen = set()

        for proc in psutil.process_iter(["pid", "name", "create_time", "status"]):
            try:
                info = proc.info
                pid = info["pid"]
                create_time = info.get("create_time") or 0.0
                key = (pid, create_time)
                seen.add(key)
                io = proc.io_counters()

                stat = self.procs.get(key)
                if stat is None:
                    stat = ProcStat(pid=pid, create_time=create_time)
                    try:
                        stat.username = (proc.username() or "").split("\\")[-1]
                    except Exception:
                        stat.username = ""
                    stat.read_bytes = io.read_bytes
                    stat.write_bytes = io.write_bytes
                    stat.read_count = io.read_count
                    stat.write_count = io.write_count
                    stat.last_seen = now
                    self.procs[key] = stat
                else:
                    dt = max(now - stat.last_seen, 1e-6)
                    dw = io.write_bytes - stat.write_bytes
                    dr = io.read_bytes - stat.read_bytes
                    dwc = io.write_count - stat.write_count
                    # counter went down: pid got reused, ignore
                    if dw >= 0:
                        instant = dw / dt
                        stat.write_rate = instant if self.sample_count < 2 else (0.55 * instant + 0.45 * stat.write_rate)
                        stat.session_write += dw
                    if dr >= 0:
                        instant_r = dr / dt
                        stat.read_rate = instant_r if self.sample_count < 2 else (0.55 * instant_r + 0.45 * stat.read_rate)
                        stat.session_read += dr
                    if dwc >= 0:
                        stat.write_ops_rate = dwc / dt
                    stat.read_bytes = io.read_bytes
                    stat.write_bytes = io.write_bytes
                    stat.read_count = io.read_count
                    stat.write_count = io.write_count
                    stat.last_seen = now

                stat.name = info.get("name") or "?"
                stat.status = info.get("status") or ""
            except (psutil.NoSuchProcess, psutil.AccessDenied, psutil.ZombieProcess):
                continue
            except Exception:
                continue

        # drop exited processes, keep what they wrote in the totals
        for key in list(self.procs.keys()):
            if key not in seen:
                self.known_exited_writes += self.procs[key].session_write
                del self.procs[key]

        self.sample_count += 1

    def rows(self, group_by_app: bool = False) -> list:
        with self.lock:
            return self._rows_locked(group_by_app)

    def _rows_locked(self, group_by_app: bool = False) -> list:
        stats = list(self.procs.values())
        if not group_by_app:
            return [
                Row(
                    key=f"pid:{s.pid}:{s.create_time}",
                    pid_label=str(s.pid),
                    name=s.name,
                    username=s.username,
                    exe=s.exe,
                    pids=[s.pid],
                    members=[s],
                    read_rate=s.read_rate,
                    write_rate=s.write_rate,
                    write_ops_rate=s.write_ops_rate,
                    session_read=s.session_read,
                    session_write=s.session_write,
                )
                for s in stats
            ]

        groups: dict = {}
        for s in stats:
            gkey = f"app:{(s.name or '?').lower()}:{(s.exe or '').lower()}"
            row = groups.get(gkey)
            if row is None:
                row = Row(key=gkey, pid_label="", name=s.name, username=s.username, exe=s.exe)
                groups[gkey] = row
            row.members.append(s)
            if not row.exe and s.exe:
                row.exe = s.exe
            row.pids.append(s.pid)
            row.read_rate += s.read_rate
            row.write_rate += s.write_rate
            row.write_ops_rate += s.write_ops_rate
            row.session_read += s.session_read
            row.session_write += s.session_write
        for row in groups.values():
            row.pid_label = f"{len(row.pids)}×"
            row.members.sort(key=lambda m: m.write_rate, reverse=True)
        return list(groups.values())

    @staticmethod
    def sort_rows(rows: list, sort_mode: str) -> list:
        if sort_mode == "write_rate":
            rows.sort(key=lambda r: (r.write_rate, r.session_write), reverse=True)
        elif sort_mode == "session_write":
            rows.sort(key=lambda r: (r.session_write, r.write_rate), reverse=True)
        elif sort_mode == "read_rate":
            rows.sort(key=lambda r: (r.read_rate, r.session_read), reverse=True)
        elif sort_mode == "session_read":
            rows.sort(key=lambda r: (r.session_read, r.read_rate), reverse=True)
        elif sort_mode == "write_ops":
            rows.sort(key=lambda r: (r.write_ops_rate, r.write_rate), reverse=True)
        elif sort_mode == "name":
            rows.sort(key=lambda r: r.name.lower())
        return rows

    def enrich_stat(self, stat: ProcStat):
        """Load exe/cmdline for one process (slow on Windows, so on demand only)."""
        if stat is None or stat.details_loaded:
            return
        stat.details_loaded = True
        try:
            proc = psutil.Process(stat.pid)
            try:
                if abs(proc.create_time() - stat.create_time) > 1.0:
                    return  # PID was reused by another process
            except Exception:
                pass
            try:
                stat.exe = proc.exe() or stat.exe
            except Exception:
                pass
            try:
                stat.cmdline = " ".join(str(x) for x in (proc.cmdline() or [])) or stat.cmdline
            except Exception:
                pass
            if not stat.username:
                try:
                    stat.username = (proc.username() or "").split("\\")[-1]
                except Exception:
                    pass
        except Exception:
            pass

    def open_files_for(self, pid: int):
        try:
            proc = psutil.Process(pid)
            try:
                files = proc.open_files()
                return [f.path for f in files if f.path], None
            except AttributeError:
                return [], "open_files() is not available on this platform."
        except psutil.NoSuchProcess:
            return [], "Process has exited."
        except psutil.AccessDenied:
            return [], "Access denied — try running as Administrator / with sudo."
        except Exception as exc:  # pragma: no cover
            return [], f"Could not read open files: {exc}"

    def export_data(self, rows: list) -> dict:
        with self.lock:
            return self._export_data_locked(rows)

    def _export_data_locked(self, rows: list) -> dict:
        return {
            "tool": "DiskWatch",
            "version": __version__,
            "exported_at": datetime.now().isoformat(timespec="seconds"),
            "session_started_at": self.started_wall.isoformat(timespec="seconds"),
            "session_seconds": round(time.monotonic() - self.started_at, 1),
            "system": {
                "platform": platform.platform(),
                "write_rate_Bps": round(self.sys_write_rate, 1),
                "read_rate_Bps": round(self.sys_read_rate, 1),
                "session_write_bytes": self.sys_session_write,
                "session_read_bytes": self.sys_session_read,
            },
            "processes": [
                {
                    "pids": r.pids,
                    "name": r.name,
                    "user": r.username,
                    "exe": r.exe,
                    "write_rate_Bps": round(r.write_rate, 1),
                    "read_rate_Bps": round(r.read_rate, 1),
                    "session_write_bytes": r.session_write,
                    "session_read_bytes": r.session_read,
                    "cmdline": r.members[0].cmdline if r.members else "",
                }
                for r in rows
            ],
        }


class Keyboard:
    def __enter__(self):
        self._old = None
        if os.name != "nt":
            import termios
            import tty

            self._fd = sys.stdin.fileno()
            self._old = termios.tcgetattr(self._fd)
            tty.setcbreak(self._fd)
        return self

    def __exit__(self, *exc):
        if os.name != "nt" and self._old is not None:
            import termios

            termios.tcsetattr(self._fd, termios.TCSADRAIN, self._old)
        return False

    def poll(self):
        """Keys pressed since the last call."""
        keys = []
        if os.name == "nt":
            import msvcrt

            while msvcrt.kbhit():
                ch = msvcrt.getch()
                if ch in (b"\x00", b"\xe0"):
                    code = msvcrt.getch()
                    keys.append({b"H": "UP", b"P": "DOWN", b"I": "PGUP", b"Q": "PGDN",
                                 b"G": "HOME", b"O": "END", b"K": "LEFT", b"M": "RIGHT"}.get(code, ""))
                elif ch == b"\r":
                    keys.append("ENTER")
                elif ch == b"\x1b":
                    keys.append("ESC")
                elif ch == b"\t":
                    keys.append("TAB")
                elif ch == b"\x03":
                    keys.append("CTRL_C")
                else:
                    try:
                        keys.append(ch.decode("utf-8", errors="ignore"))
                    except Exception:
                        pass
            return [k for k in keys if k]

        import select

        while True:
            ready, _, _ = select.select([sys.stdin], [], [], 0)
            if not ready:
                break
            data = os.read(sys.stdin.fileno(), 32)
            if not data:
                break
            text = data.decode("utf-8", errors="ignore")
            i = 0
            while i < len(text):
                ch = text[i]
                if ch == "\x1b":
                    seq = text[i:i + 6]
                    mapping = {
                        "\x1b[A": "UP", "\x1b[B": "DOWN", "\x1b[C": "RIGHT", "\x1b[D": "LEFT",
                        "\x1b[5~": "PGUP", "\x1b[6~": "PGDN", "\x1b[H": "HOME", "\x1b[F": "END",
                        "\x1bOA": "UP", "\x1bOB": "DOWN",
                    }
                    matched = None
                    for seq_candidate, name in mapping.items():
                        if seq.startswith(seq_candidate):
                            matched = (seq_candidate, name)
                            break
                    if matched:
                        keys.append(matched[1])
                        i += len(matched[0])
                    else:
                        keys.append("ESC")
                        i += 1
                elif ch in ("\r", "\n"):
                    keys.append("ENTER"); i += 1
                elif ch == "\t":
                    keys.append("TAB"); i += 1
                elif ch == "\x7f":
                    keys.append("BACKSPACE"); i += 1
                elif ch == "\x03":
                    keys.append("CTRL_C"); i += 1
                else:
                    keys.append(ch); i += 1
            if len(data) < 32:
                break
        return keys


class TUI:
    def __init__(self, monitor: DiskMonitor, args):
        self.mon = monitor
        self.interval = max(0.2, args.interval)
        self.group_by_app = args.group
        self.only_writers = not args.all
        self.sort_idx = 0
        self.selected = 0
        self.scroll = 0
        self.detail_scroll = 0
        self.focus_detail = False
        self.detail_expanded = True
        self.paused = False
        self.filter_text = ""
        self.filter_editing = False
        self.show_help = False
        self.status_msg = ""
        self.status_until = 0.0
        self.history: dict = {}
        self.seen_files: dict = {}  # row key -> {path: time seen}
        self.last_detail_key = None
        self.cached_detail_files = []
        self.cached_detail_error = None
        self.data_version = 0
        self._stop = threading.Event()
        self._prev_frame = None
        self._prev_size = None
        self._last_files_fetch = 0.0
        self._last_files_key = None

    def visible_rows(self) -> list:
        rows = self.mon.rows(group_by_app=self.group_by_app)
        if self.only_writers:
            rows = [r for r in rows if r.write_rate > 0 or r.session_write > 0 or r.read_rate > 0]
        if self.filter_text:
            needle = self.filter_text.lower()
            rows = [
                r for r in rows
                if needle in r.name.lower()
                or needle in str(r.pid_label).lower()
                or needle in r.exe.lower()
                or any(needle in str(pid) for pid in r.pids)
                or (r.members and needle in r.members[0].cmdline.lower())
            ]
        sort_mode = SORT_MODES[self.sort_idx][0]
        return self.mon.sort_rows(rows, sort_mode)

    def set_status(self, msg: str, seconds: float = 4.0):
        self.status_msg = msg
        self.status_until = time.monotonic() + seconds

    def detail_lines(self, row: Row, width: int) -> list:
        lines = []
        if row is None:
            return ["No process selected."]
        first = row.members[0] if row.members else None
        user_status = f"   User: {row.username or '?'}   Status: {first.status or '?'}" if first else ""
        lines.append(f"{row.name}   PID(s): {', '.join(str(p) for p in row.pids[:12])}"
                     + (" …" if len(row.pids) > 12 else "") + user_status)
        lines.append(
            f"Write: {human_rate(row.write_rate)}   Read: {human_rate(row.read_rate)}   "
            f"Write ops: {row.write_ops_rate:.0f}/s   │   "
            f"Session — written: {human_bytes(row.session_write)}   read: {human_bytes(row.session_read)}"
        )

        if self.group_by_app and len(row.members) > 1:
            lines.append(f"Processes in this application ({len(row.members)}), biggest writers first:")
            for m in row.members[:12]:
                lines.append(f"  PID {m.pid:<7} {human_rate(m.write_rate):>12}  session {human_bytes(m.session_write):>10}  {truncate(m.cmdline, max(10, width - 45))}")
            lines.append("Tip: press g to ungroup and inspect one process (and its open files) at a time.")
        else:
            now_str = datetime.now().strftime("%H:%M:%S")
            seen = self.seen_files.setdefault(row.key, {})
            for path in self.cached_detail_files:
                seen[path] = now_str
            if len(seen) > 200:
                for old in list(seen.keys())[: len(seen) - 200]:
                    del seen[old]
            lines.append("")
            if self.cached_detail_error:
                lines.append("Open / recently modified files:")
                lines.append(f"  {self.cached_detail_error}")
                lines.append("  Note: another process may still be the real writer even if a file is open here.")
            elif seen:
                lines.append("Open / recently seen files (potential write targets):")
                for path, when in list(seen.items())[-30:]:
                    lines.append(f"  [{when}] {path}")
            else:
                lines.append("Open / recently seen files: (none reported by the OS right now)")
            exe_to_show = row.exe or (first.exe if first else "")
            if exe_to_show:
                lines.extend(wrap(f"Path: {exe_to_show}", width))
            if first and first.cmdline:
                lines.extend(wrap(f"Command: {first.cmdline}", width))
            hist = self.history.get(row.key, [])
            if hist:
                lines.append(f"Write history: {sparkline(hist, max(10, min(50, width - 16)))}  peak {human_rate(max(hist))}")
            lines.extend(wrap("Note: the OS reports open files, not a per-file write log. A listed file is one "
                              "this process has open / had open — use the write rate above to confirm active writing.", width))
        return lines

    def render(self, rows: list):
        term = shutil.get_terminal_size((120, 32))
        width, height = term.columns, term.lines
        out = []
        selected_row = rows[self.selected] if rows and 0 <= self.selected < len(rows) else None

        elapsed = int(time.monotonic() - self.mon.started_at)
        title = f" DiskWatch v{__version__} — who is writing to your disk?"
        clock = datetime.now().strftime("%H:%M:%S")
        out.append(C.paint(truncate(title.ljust(max(0, width - 12)) + clock.rjust(10), width), C.BOLD, C.CYAN))
        sys_line = (
            f" System write {human_rate(self.mon.sys_write_rate)}   "
            f"read {human_rate(self.mon.sys_read_rate)}   │   "
            f"Session: written {human_bytes(self.mon.sys_session_write)} / read {human_bytes(self.mon.sys_session_read)}   │   "
            f"Uptime {elapsed // 60:02d}:{elapsed % 60:02d}   "
            f"{'[PAUSED]' if self.paused else '[LIVE]'}"
        )
        out.append(C.paint(truncate(sys_line, width), C.YELLOW if self.paused else C.GREEN))
        sort_label = SORT_MODES[self.sort_idx][1]
        mode_line = (
            f" Sort: {sort_label}   Group by app: {'ON' if self.group_by_app else 'OFF'}   "
            f"Only writers: {'ON' if self.only_writers else 'OFF'}   Processes: {len(rows)}"
        )
        if self.filter_text or self.filter_editing:
            mode_line += f"   Filter: '{self.filter_text}'"
        out.append(C.paint(truncate(mode_line, width), C.DIM))
        out.append("─" * width)

        if self.show_help:
            body = HELP_TEXT.splitlines()
            for line in body[: max(0, height - len(out) - 2)]:
                out.append(truncate(line, width))
            while len(out) < height - 1:
                out.append("")
            out.append(C.paint(truncate(" Press h / ? / Esc to close help — q quit", width), C.BG_BLUE, C.WHITE))
            self._flush(out, height, width)
            return

        col = self._columns(width)
        header = self._format_row("#", "PID", "PROCESS", "WRITE/S", "READ/S", "WRITTEN*", "READ*", "W-OPS/S", "USER", col, header=True)
        out.append(C.paint(truncate(header, width), C.BOLD, C.WHITE))

        footer_lines = 2
        detail_h = max(10, int(height * 0.38)) if self.detail_expanded else 0
        table_h = max(3, height - len(out) - detail_h - footer_lines - (1 if self.detail_expanded else 0))
        self._clamp_selection(rows, table_h)

        if not rows:
            out.append(C.paint(" No process matches. Wait a second, clear the filter (Esc) or press w to show everything.", C.YELLOW))
            for _ in range(table_h - 1):
                out.append("")
        else:
            visible = rows[self.scroll: self.scroll + table_h]
            for i, row in enumerate(visible, start=self.scroll):
                line = self._format_row(str(i + 1), row.pid_label, row.name, human_rate(row.write_rate),
                                        human_rate(row.read_rate), human_bytes(row.session_write),
                                        human_bytes(row.session_read), f"{row.write_ops_rate:.0f}", row.username, col)
                line = truncate(line, width)
                if i == self.selected:
                    line = C.paint(line.ljust(width)[:width], C.BG_BLUE, C.WHITE, C.BOLD)
                elif i == 0 and row.write_rate > 0:
                    line = C.paint(line, C.RED, C.BOLD)
                elif i == 1 and row.write_rate > 0:
                    line = C.paint(line, C.YELLOW, C.BOLD)
                elif i == 2 and row.write_rate > 0:
                    line = C.paint(line, C.YELLOW)
                out.append(line)
            for _ in range(table_h - len(visible)):
                out.append("")

        if self.detail_expanded:
            focus = "DETAILS (Tab = back to list, ↑↓ scroll)" if self.focus_detail else "DETAILS"
            out.append(C.paint(truncate(f"─ {focus} " + "─" * width, width), C.CYAN, C.BOLD))
            lines = self.detail_lines(selected_row, max(20, width - 2))
            max_scroll = max(0, len(lines) - (detail_h - 1))
            self.detail_scroll = max(0, min(self.detail_scroll, max_scroll))
            for line in lines[self.detail_scroll: self.detail_scroll + detail_h - 1]:
                out.append(truncate(" " + line, width))

        while len(out) < height - footer_lines:
            out.append("")
        if self.filter_editing:
            footer = f" Search: {self.filter_text}|   (Enter = apply, Esc = cancel/clear)"
        elif time.monotonic() < self.status_until and self.status_msg:
            footer = f" {self.status_msg}"
        else:
            footer = " ↑↓ select  Tab details  Enter expand  / search  s sort  g group  w writers  p pause  e export  h help  q quit"
        out.append(C.paint(truncate(footer, width), C.BG_BLUE, C.WHITE))
        out.append(C.paint(truncate(" * WRITTEN/READ = totals since DiskWatch started (or last reset with r). Biggest writers are on top.", width), C.DIM))
        self._flush(out, height, width)

    def _flush(self, out, height, width):
        """Rewrite only the lines that changed, each padded to full width."""
        max_w = max(1, width - 1)  # never write the very last column (autowrap)
        frame = [pad_ansi(str(x), max_w) for x in out[:height]]
        if len(frame) < height:
            frame += [" " * max_w] * (height - len(frame))
        size = (width, height)
        try:
            if self._prev_frame is None or self._prev_size != size:
                sys.stdout.write("\033[H\033[2J" + "\r\n".join(frame))
                sys.stdout.flush()
            else:
                chunks = [
                    f"\033[{i + 1};1H{line}"
                    for i, (line, old) in enumerate(zip(frame, self._prev_frame))
                    if line != old
                ]
                if chunks:
                    sys.stdout.write("".join(chunks))
                    sys.stdout.flush()
        except (OSError, ValueError):
            pass  # terminal went away, next frame will redraw
        self._prev_frame = frame
        self._prev_size = size

    @staticmethod
    def _columns(width: int):
        if width >= 110:
            return {"rank": 4, "pid": 9, "name": 28, "write": 13, "read": 13, "written": 13, "readtot": 13, "ops": 9, "user": 14}
        if width >= 85:
            return {"rank": 4, "pid": 8, "name": 20, "write": 12, "read": 12, "written": 12, "readtot": 12, "ops": 8, "user": 10}
        return {"rank": 3, "pid": 7, "name": 16, "write": 11, "read": 11, "written": 11, "readtot": 0, "ops": 0, "user": 0}

    @staticmethod
    def _format_row(rank, pid, name, write, read, written, readtot, ops, user, col, header=False):
        parts = [
            str(rank).rjust(col["rank"]),
            str(pid).ljust(col["pid"]),
            truncate(name, col["name"]).ljust(col["name"]),
            str(write).rjust(col["write"]),
            str(read).rjust(col["read"]),
            str(written).rjust(col["written"]),
        ]
        if col["readtot"]:
            parts.append(str(readtot).rjust(col["readtot"]))
        if col["ops"]:
            parts.append(str(ops).rjust(col["ops"]))
        if col["user"]:
            parts.append(truncate(user, col["user"]).ljust(col["user"]))
        return " ".join(parts)

    def _clamp_selection(self, rows, table_h):
        if not rows:
            self.selected, self.scroll = 0, 0
            return
        self.selected = max(0, min(self.selected, len(rows) - 1))
        if self.selected < self.scroll:
            self.scroll = self.selected
        elif self.selected >= self.scroll + table_h:
            self.scroll = self.selected - table_h + 1
        self.scroll = max(0, min(self.scroll, max(0, len(rows) - table_h)))

    def handle_key(self, key, rows) -> bool:
        if key == "CTRL_C":
            return False
        if self.filter_editing:
            if key == "ENTER":
                self.filter_editing = False
                self.selected = self.scroll = 0
            elif key == "ESC":
                self.filter_text = ""
                self.filter_editing = False
                self.selected = self.scroll = 0
            elif key == "BACKSPACE":
                self.filter_text = self.filter_text[:-1]
            elif len(key) == 1 and key.isprintable():
                self.filter_text += key
            return True
        if self.show_help:
            if key in ("h", "?", "ESC", "ENTER"):
                self.show_help = False
            elif key == "q":
                return False
            return True

        if key == "q" or key == "ESC":
            return False
        if key in ("h", "?"):
            self.show_help = True
        elif key == "UP":
            if self.focus_detail:
                self.detail_scroll = max(0, self.detail_scroll - 1)
            else:
                self.selected = max(0, self.selected - 1)
        elif key == "DOWN":
            if self.focus_detail:
                self.detail_scroll += 1
            else:
                self.selected = min(max(0, len(rows) - 1), self.selected + 1)
        elif key == "PGUP":
            if self.focus_detail:
                self.detail_scroll = max(0, self.detail_scroll - 10)
            else:
                self.selected = max(0, self.selected - 10)
        elif key == "PGDN":
            if self.focus_detail:
                self.detail_scroll += 10
            else:
                self.selected = min(max(0, len(rows) - 1), self.selected + 10)
        elif key == "HOME":
            if not self.focus_detail:
                self.selected = 0
        elif key == "END":
            if not self.focus_detail:
                self.selected = max(0, len(rows) - 1)
        elif key == "TAB":
            self.focus_detail = not self.focus_detail
        elif key == "ENTER":
            self.detail_expanded = not self.detail_expanded
        elif key == "/":
            self.filter_editing = True
        elif key == "s":
            self.sort_idx = (self.sort_idx + 1) % len(SORT_MODES)
            self.selected = self.scroll = 0
            self.set_status(f"Sort: {SORT_MODES[self.sort_idx][1]}")
        elif key == "g":
            self.group_by_app = not self.group_by_app
            self.selected = self.scroll = 0
            self.last_detail_key = None
            self.set_status(f"Group by application: {'ON' if self.group_by_app else 'OFF'}")
        elif key == "w":
            self.only_writers = not self.only_writers
            self.selected = self.scroll = 0
            self.set_status(f"Only active writers: {'ON' if self.only_writers else 'OFF'}")
        elif key in ("p", " "):
            self.paused = not self.paused
            self.set_status("Paused" if self.paused else "Resumed")
        elif key == "r":
            self.mon.reset_session()
            self.history.clear()
            self.seen_files.clear()
            self.set_status("Session counters reset.")
        elif key == "e":
            fname = f"diskwatch_report_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json"
            try:
                with open(fname, "w", encoding="utf-8") as fh:
                    json.dump(self.mon.export_data(rows), fh, indent=2, ensure_ascii=False)
                self.set_status(f"Report exported: {fname}")
            except OSError as exc:
                self.set_status(f"Export failed: {exc}")
        return True

    def _sync_selected_details(self, rows):
        """Exe/cmdline once per process, open files at most every 3 s."""
        if not rows or not (0 <= self.selected < len(rows)):
            return
        row = rows[self.selected]
        changed = row.key != self.last_detail_key
        if changed:
            self.last_detail_key = row.key
            self.detail_scroll = 0
            self.seen_files.setdefault(row.key, {})
            if row.members:
                self.mon.enrich_stat(row.members[0])
        if not self.detail_expanded or (self.group_by_app and len(row.members) > 1):
            return
        now = time.monotonic()
        if row.pids and (changed or row.key != self._last_files_key or now - self._last_files_fetch >= 3.0):
            files, err = self.mon.open_files_for(row.pids[0])
            self.cached_detail_files = files
            self.cached_detail_error = err
            self._last_files_fetch = now
            self._last_files_key = row.key

    def _sample_loop(self):
        while not self._stop.is_set():
            if not self.paused:
                try:
                    self.mon.update()
                except Exception:
                    pass
                self.data_version += 1
            self._stop.wait(0.1 if self.paused else self.interval)

    def run(self):
        rows: list = []
        use_alt = sys.stdout.isatty()
        sampler = threading.Thread(target=self._sample_loop, name="diskwatch-sampler", daemon=True)
        if use_alt:
            # alt screen, hide cursor, no autowrap
            sys.stdout.write("\033[?1049h\033[?25l\033[?7l")
            sys.stdout.flush()
        try:
            sampler.start()
            with Keyboard() as kb:
                last_version = -1
                last_clock = None
                status_was_visible = False
                force_render = True
                while True:
                    keys = kb.poll()
                    for key in keys:
                        if not self.handle_key(key, rows):
                            return
                        force_render = True
                    if keys and rows:
                        rows = self.visible_rows()
                        self._sync_selected_details(rows)

                    if self.data_version != last_version:
                        last_version = self.data_version
                        rows = self.visible_rows()
                        if rows and 0 <= self.selected < len(rows):
                            row = rows[self.selected]
                            self.history.setdefault(row.key, deque(maxlen=80)).append(row.write_rate)
                        self._sync_selected_details(rows)
                        force_render = True

                    clock = datetime.now().strftime("%H:%M:%S")
                    if clock != last_clock:
                        last_clock = clock
                        force_render = True
                    status_visible = bool(self.status_msg and time.monotonic() < self.status_until)
                    if status_was_visible and not status_visible:
                        force_render = True
                    status_was_visible = status_visible

                    if force_render:
                        self.render(rows)
                        force_render = False
                    time.sleep(0.03)
        except KeyboardInterrupt:
            pass
        finally:
            self._stop.set()
            sampler.join(timeout=2.0)
            if use_alt:
                sys.stdout.write("\033[?7h\033[?25h\033[?1049l")
                sys.stdout.flush()


HELP_TEXT = """\
DiskWatch — Help

GOAL
  Show which processes write the most to your disk / SSD, in real time.
  The biggest writers are always at the top of the list.

KEYS
  ↑ / ↓            Select a process
  PgUp / PgDn      Scroll by 10
  Home / End       First / last process
  Tab              Switch between the process list and the details pane
  Enter            Expand / collapse details
  /                Search (name, PID, path, command line) — Enter applies, Esc clears
  s                Change sort: write rate → total written → read rate → ...
  g                Group processes by application (e.g. all Chrome processes together)
  w                Toggle: only processes that are actually writing/reading
  p or Space       Pause / resume sampling
  r                Reset the 'session' totals
  e                Export a JSON report (diskwatch_report_*.json)
  h / ?            This help
  q / Esc          Quit

READING THE TABLE
  WRITE/S          Current write speed of the process
  READ/S           Current read speed
  WRITTEN*         Total written since DiskWatch started (or last reset)
  READ*            Total read since DiskWatch started
  W-OPS/S          Number of write operations per second

DETAILS PANE
  Shows the executable path, full command line, session totals, a small
  write-history graph, and the files the process currently has open (or
  had open while selected). Those files are the potential write targets.

IMPORTANT LIMITATIONS
  • Operating systems do not provide a standard per-file write log to
    normal user programs. DiskWatch therefore shows open files, not a
    guaranteed 'this exact file received X bytes' record.
  • Processes owned by other users / the system may be hidden or show
    'Access denied'. Run the terminal as Administrator (Windows) or
    with sudo (Linux/macOS) to see more.
  • A process that writes in very short bursts between two samples may
    appear with a smoothed / averaged rate.

SSD TIP
  A healthy idle system should usually be close to 0 B/s most of the time.
  If the same process writes continuously (e.g. several MB/s for hours,
  logs, caches, databases, indexing, telemetry...), investigate that
  process first — that is what wears an SSD and can slow a machine down.
"""


def print_table(rows, monitor: DiskMonitor, top: int = 20):
    rows = rows[:top] if top else rows
    print(f"\nDiskWatch — {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print(f"System write {human_rate(monitor.sys_write_rate)} | read {human_rate(monitor.sys_read_rate)} | "
          f"session written {human_bytes(monitor.sys_session_write)}")
    print(f"{'#':>3} {'PID':<9} {'PROCESS':<26} {'WRITE/S':>12} {'READ/S':>12} {'WRITTEN':>12} {'READ':>12}  USER")
    print("-" * 104)
    for i, r in enumerate(rows, 1):
        print(f"{i:>3} {r.pid_label:<9} {truncate(r.name, 26):<26} {human_rate(r.write_rate):>12} "
              f"{human_rate(r.read_rate):>12} {human_bytes(r.session_write):>12} {human_bytes(r.session_read):>12}  {r.username}")
    if not rows:
        print("No writing process detected yet — wait a few seconds and try again.")


def non_interactive(args) -> int:
    monitor = DiskMonitor()
    monitor.update()
    duration = args.duration if args.duration else (args.interval * 2 if args.once or args.json else 0)
    end = time.monotonic() + max(duration, args.interval)
    try:
        while time.monotonic() < end:
            time.sleep(args.interval)
            monitor.update()
    except KeyboardInterrupt:
        pass

    rows = monitor.rows(group_by_app=args.group)
    if not args.all:
        rows = [r for r in rows if r.write_rate > 0 or r.session_write > 0 or r.read_rate > 0]
    if args.filter:
        needle = args.filter.lower()
        rows = [r for r in rows if needle in r.name.lower() or needle in r.exe.lower()
                or any(needle in str(p) for p in r.pids)]
    rows = monitor.sort_rows(rows, "session_write" if args.duration else "write_rate")
    for r in (rows if (args.json or args.csv) else rows[: (args.top or 25)]):
        if r.members:
            monitor.enrich_stat(r.members[0])
            if not r.exe:
                r.exe = r.members[0].exe

    if args.json:
        print(json.dumps(monitor.export_data(rows), indent=2, ensure_ascii=False))
    elif args.csv:
        with open(args.csv, "w", newline="", encoding="utf-8") as fh:
            writer = csv.writer(fh)
            writer.writerow(["rank", "pids", "process", "user", "exe", "write_rate_Bps", "read_rate_Bps",
                             "session_write_bytes", "session_read_bytes", "cmdline"])
            for i, r in enumerate(rows, 1):
                writer.writerow([i, ";".join(str(p) for p in r.pids), r.name, r.username, r.exe,
                                 round(r.write_rate, 1), round(r.read_rate, 1), r.session_write,
                                 r.session_read, r.members[0].cmdline if r.members else ""])
        print(f"CSV written to {args.csv} ({len(rows)} processes)")
    else:
        print_table(rows, monitor, top=args.top or 25)
        print("\nTip: run 'python diskwatch.py' in a terminal for the live interactive view.")
    return 0


def parse_args(argv=None):
    parser = argparse.ArgumentParser(
        prog="diskwatch.py",
        description="Show which processes write the most to your disk / SSD, in real time.",
    )
    parser.add_argument("--version", action="version", version=f"DiskWatch {__version__}")
    parser.add_argument("-i", "--interval", type=float, default=1.0, help="Refresh interval in seconds (default: 1.0)")
    parser.add_argument("--once", action="store_true", help="Print one table and exit (no interactive UI)")
    parser.add_argument("--duration", type=float, default=0, help="Monitor for N seconds, then print the biggest writers and exit")
    parser.add_argument("--json", action="store_true", help="Print a JSON report and exit")
    parser.add_argument("--csv", metavar="FILE", help="Write a CSV report to FILE and exit")
    parser.add_argument("--top", type=int, default=0, help="Limit output to the top N processes")
    parser.add_argument("--group", action="store_true", help="Group processes by application")
    parser.add_argument("--all", action="store_true", help="Show all processes, even those not writing")
    parser.add_argument("--filter", default="", help="Only show processes matching this text")
    parser.add_argument("--no-color", action="store_true", help="Disable colours")
    return parser.parse_args(argv)


def main(argv=None) -> int:
    args = parse_args(argv)
    if args.no_color or os.environ.get("NO_COLOR") or not sys.stdout.isatty():
        C.enabled = False

    interactive = sys.stdout.isatty() and sys.stdin.isatty() and not (args.once or args.json or args.csv or args.duration)
    if not interactive:
        return non_interactive(args)

    monitor = DiskMonitor()
    tui = TUI(monitor, args)
    tui.run()
    rows = monitor.sort_rows(monitor.rows(group_by_app=args.group), "session_write")
    rows = [r for r in rows if r.session_write > 0][:5]
    print(f"\nDiskWatch stopped. Session: {human_bytes(monitor.sys_session_write)} written in total (system counters).")
    if rows:
        print("Biggest writers during this session:")
        for i, r in enumerate(rows, 1):
            print(f"  {i}. {r.name} (PID {r.pid_label}) — {human_bytes(r.session_write)} written")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
