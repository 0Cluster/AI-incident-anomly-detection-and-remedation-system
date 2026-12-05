#!/usr/bin/env python3
"""Measure one child command with the standard library only.

Reports wall time, user/sys CPU time, peak RSS, and exit status as JSON. Each
invocation runs one child so `ru_maxrss` belongs to that child alone. No
network or elevated privileges are used.
"""

from __future__ import annotations

import json
import resource
import subprocess
import sys
import time


def main() -> int:
    command = sys.argv[1:]
    if not command:
        print(json.dumps({"error": "usage: measure-resources.py <command> [args...]"}))
        return 2
    started = time.monotonic()
    completed = subprocess.run(  # noqa: S603 - fixed local command
        command,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
        check=False,
    )
    wall_ms = (time.monotonic() - started) * 1000.0
    usage = resource.getrusage(resource.RUSAGE_CHILDREN)
    print(
        json.dumps(
            {
                "command": command,
                "exit": completed.returncode,
                "wall_ms": round(wall_ms, 1),
                "user_ms": round(usage.ru_utime * 1000.0, 1),
                "sys_ms": round(usage.ru_stime * 1000.0, 1),
                "max_rss_kib": usage.ru_maxrss,
            }
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
