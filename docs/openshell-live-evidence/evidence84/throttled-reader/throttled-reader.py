"""Throttle only bridge stdout in the 8.4 disposable qualification."""
import array
import ctypes
import fcntl
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import termios
import time

workspace = Path(__file__).parent
exe = str(workspace.parent / "runtime82/target/debug/openshell")
args = [exe, *sys.argv[1:]]
if "sandbox-guest-bridge" not in args:
    os.execv(exe, args)

parent = os.getpid()
libc = ctypes.CDLL(None, use_errno=True)
def bind_to_parent():
    if libc.prctl(1, signal.SIGTERM, 0, 0, 0) or os.getppid() != parent:
        os._exit(125)

flag = workspace / "throttle-reader"
record = workspace / "throttled-reader.ndjson"
with subprocess.Popen(args, stdout=subprocess.PIPE, preexec_fn=bind_to_parent) as proc:
    fd = proc.stdout.fileno()
    capacity = fcntl.fcntl(fd, fcntl.F_SETPIPE_SZ, 4096)
    report = False
    while True:
        if flag.exists():
            time.sleep(0.25)
            available = array.array("i", [0])
            fcntl.ioctl(fd, termios.FIONREAD, available, True)
            if available[0] == capacity and not report:
                with record.open("a") as out:
                    print(json.dumps({"read_bytes_per_second": 8192,
                        "pipe_capacity": capacity, "buffered_bytes": available[0],
                        "bridge_pid": parent, "openshell_pid": proc.pid}), file=out)
                report = True
            limit = 2048
        else:
            report = False
            limit = 65536
        if not (data := os.read(fd, limit)):
            break
        remaining = memoryview(data)
        while remaining:
            remaining = remaining[os.write(sys.stdout.fileno(), remaining):]
    raise SystemExit(proc.wait())
