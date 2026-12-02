<div align="center">

# DiskWatch

**Find out which processes are writing to your disk — in real time.**

[![Python](https://img.shields.io/badge/Python-3.9%2B-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![Platform](https://img.shields.io/badge/Platform-Windows%20%7C%20Linux%20%7C%20macOS-lightgrey)](#)
[![Dependency](https://img.shields.io/badge/Dependency-psutil-green)](https://pypi.org/project/psutil/)
[![License](https://img.shields.io/badge/License-MIT-yellow)](LICENSE)

</div>

---

## Overview

DiskWatch is a lightweight, cross-platform console tool that shows which applications and processes are reading from and writing to your disk, sorted with the **biggest writers first**.

It is built for situations like:

- A driver, service or application writing continuously and **wearing out an SSD**
- A process slowing the machine down with constant disk activity
- Unexpected disk usage on a system that should be idle

```text
 DiskWatch v1.0.1 — who is writing to your disk?                  19:10:51
 System write 138.6 KiB/s   read 0 B/s   |   Session: written 7.2 MiB   [LIVE]
 Sort: Write rate ↓   Group by app: OFF   Only writers: ON   Processes: 58
────────────────────────────────────────────────────────────────────────────
   # PID       PROCESS                    WRITE/S       READ/S     WRITTEN*
   2 4996      brave.exe                 23.0 KiB/s    23.5 KiB/s     1.0 MiB
   3 33804     brave.exe                  6.6 KiB/s     4.1 KiB/s    13.2 MiB
   ... Others ...
```

## Features

- **Live per-process I/O monitoring** — write/read throughput, I/O operations per second, and session totals
- **Biggest writers first** — the top writers are pinned to the top of the list and highlighted
- **System-wide header** — total disk throughput and session totals for the whole machine
- **Process details pane** — executable path, full command line, write-history sparkline, and the files the process has open
- **Group by application** — merge multi-process apps (browsers, Electron apps, etc.) into a single row
- **Search, sorting and filtering** — by name, PID, path or command line
- **Smooth, flicker-free UI** — differential rendering: only changed lines are redrawn, and sampling runs in a background thread
- **Script-friendly modes** — one-shot output, timed monitoring sessions, JSON and CSV reports
- **Single file, one dependency** — just `diskwatch.py` and `psutil`

## Quick Start

### Requirements

- Python 3.9 or newer
- [psutil](https://pypi.org/project/psutil/)

### Install & Run

```bash
git clone https://github.com/v3ktacode/diskwatch.git
cd diskwatch
pip install -r requirements.txt
python diskwatch.py
```

That's it — no arguments needed.

> [!TIP]
> To inspect processes owned by the system or other users, run DiskWatch elevated: an **Administrator terminal** on Windows, or `sudo python diskwatch.py` on Linux/macOS.

## Usage

### Interactive mode

```bash
python diskwatch.py
```

### Non-interactive modes

| Command | Description |
|---|---|
| `python diskwatch.py --once` | Print a single snapshot and exit |
| `python diskwatch.py --duration 30` | Monitor for 30 seconds, then print a session summary |
| `python diskwatch.py --duration 60 --top 10` | Same, limited to the top 10 writers |
| `python diskwatch.py --json` | Print a JSON report |
| `python diskwatch.py --csv report.csv` | Write a CSV report |
| `python diskwatch.py --group` | Group processes by application |
| `python diskwatch.py --all` | Include processes with no disk activity |
| `python diskwatch.py --interval 0.5` | Refresh every 0.5 seconds |
| `python diskwatch.py --filter chrome` | Only show matching processes |

Run `python diskwatch.py --help` for the full list of options.

## Interactive Controls

| Key | Action |
|---|---|
| `↑` / `↓` | Select a process |
| `PgUp` / `PgDn` | Scroll by 10 rows |
| `Home` / `End` | Jump to the first / last process |
| `Tab` | Switch focus between the process list and the details pane |
| `Enter` | Expand / collapse the details pane |
| `/` | Search by name, PID, path or command line (`Enter` applies, `Esc` clears) |
| `s` | Cycle sort mode (write rate → session total → read rate → …) |
| `g` | Group / ungroup processes by application |
| `w` | Toggle between active writers only / all processes |
| `p` or `Space` | Pause / resume |
| `r` | Reset session counters |
| `e` | Export a JSON report (`diskwatch_report_*.json`) |
| `h` / `?` | Built-in help |
| `q` / `Esc` | Quit |

## Reading the Results

| Column | Meaning |
|---|---|
| `WRITE/S` | Current write throughput of the process |
| `READ/S` | Current read throughput of the process |
| `WRITTEN*` | Total written since DiskWatch started (or the last reset with `r`) |
| `READ*` | Total read since DiskWatch started |
| `W-OPS/S` | Write operations per second |

Selecting a process opens a details pane with its executable path, full command line, session totals, a write-history graph, and the files it currently has open — or had open while selected — with timestamps. Those files are its potential write targets.

> [!TIP]
> A healthy idle system should sit close to **0 B/s** most of the time. If the same process keeps writing for hours (verbose logs, cache rebuilds, databases, indexing, telemetry…), that process is the first thing to investigate: sustained writes are what wear out SSDs and make systems feel slow.

## Limitations

> [!IMPORTANT]
> Operating systems do not expose a per-file write log to regular user programs. DiskWatch therefore shows the files a process has **open**, not an exact byte-per-file accounting. Cross-check the file list with the process's write rate to confirm active writing.

- Processes belonging to other users or the system may be hidden, or report *Access denied*, unless DiskWatch runs elevated.
- Very short write bursts between two samples are reported as a smoothed average rate.

## Project Structure

```text
diskwatch/
├── diskwatch.py      # the whole tool (single file)
├── requirements.txt  # psutil
├── README.md
├── LICENSE           # MIT
├── .gitignore
├── .gitattributes
└── .editorconfig
```

## Roadmap

- [ ] Per-file write attribution (ETW on Windows, fanotify/eBPF on Linux)
- [ ] Long-term per-process history and graphs
- [ ] Alerts (e.g. “process X wrote more than N GB in one hour”)
- [ ] SSD wear estimation (TBW)

## Contributing

Issues and pull requests are welcome.

1. Fork the repository
2. Create a branch: `git checkout -b my-change`
3. Commit your changes: `git commit -m "Describe the change"`
4. Push and open a pull request

## Changelog

### v1.0.1

- Fixed display corruption (ghost characters, overlapping lines) with a padded, differential renderer
- Smoother UI: background sampling thread, lazy exe/command-line loading, throttled open-file refreshes

### v1.0.0

- Initial release

## License

Released under the [MIT License](LICENSE).
