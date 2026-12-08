#!/usr/bin/env python3
"""
fs_test.py — Quick deploy/undeploy test script for all functional splits
=========================================================================
Usage:
    python3 fs_test.py deploy fs8
    python3 fs_test.py deploy fs2
    python3 fs_test.py deploy fs72
    python3 fs_test.py undeploy fs8
    python3 fs_test.py undeploy fs2
    python3 fs_test.py undeploy fs72
    python3 fs_test.py status          ← show current deployed split
    python3 fs_test.py reset           ← undeploy whatever is currently running
    python3 fs_test.py cycle fs8       ← deploy, wait, undeploy (smoke test)

Run from: smo/
"""

import sys
import time
import subprocess
from pathlib import Path

# Load .env before importing fs_interface
from dotenv import load_dotenv
load_dotenv(Path(__file__).resolve().parent.parent / ".env")

from fs_interface import (
    deploy_split,
    undeploy_split,
    get_current_split,
    find_active_service,
)

SEP  = "─" * 60
SEP2 = "═" * 60

VALID = {"fs8", "fs2", "fs72"}

DEPLOY_ORDER = {
    "fs8":  ["ocudu-gnb-fs8"],
    "fs2":  ["ocudu-cu", "ocudu-du-fs2"],
    "fs72": ["ptp-master", "ptp-client", "ru-emulator", "ocudu-gnb-fs72"],
}

UNDEPLOY_ORDER = {
    "fs8":  ["ocudu-gnb-fs8"],
    "fs2":  ["ocudu-du-fs2", "ocudu-cu"],
    "fs72": ["ocudu-gnb-fs72", "ru-emulator", "ptp-client", "ptp-master"],
}


def show_pods():
    result = subprocess.run(
        ["kubectl", "get", "pods", "-A", "--no-headers"],
        capture_output=True, text=True
    )
    ocudu_pods = [l for l in result.stdout.split("\n")
                  if any(x in l for x in
                         ["fs8", "fs2", "ocudu-cu", "fs7", "ptp", "ru-emulator"])]
    if ocudu_pods:
        print("\nRunning pods:")
        for p in ocudu_pods:
            print(f"  {p}")
    else:
        print("\n  (no ocudu/fs pods running)")


def cmd_status():
    print(SEP2)
    print("  CURRENT STATUS")
    print(SEP2)
    current = get_current_split()
    if current:
        print(f"  Active split (helm):  {current.upper()}")
    else:
        print("  Active split (helm):  NONE")
    show_pods()
    print()


def cmd_deploy(fs: str):
    print(SEP2)
    print(f"  DEPLOYING {fs.upper()}")
    print(f"  Order: {' → '.join(DEPLOY_ORDER[fs])}")
    print(SEP2)

    t0 = time.time()
    ok, msg = deploy_split(fs)
    elapsed = time.time() - t0

    print()
    if ok:
        print(f"  ✅ SUCCESS ({elapsed:.1f}s): {msg}")
    else:
        print(f"  ❌ FAILED  ({elapsed:.1f}s): {msg}")

    show_pods()
    print()
    return ok


def cmd_undeploy(fs: str):
    print(SEP2)
    print(f"  UNDEPLOYING {fs.upper()}")
    print(f"  Order: {' → '.join(UNDEPLOY_ORDER[fs])}")
    print(SEP2)

    t0 = time.time()
    ok, msg = undeploy_split(fs)
    elapsed = time.time() - t0

    print()
    if ok:
        print(f"  ✅ SUCCESS ({elapsed:.1f}s): {msg}")
    else:
        print(f"  ❌ FAILED  ({elapsed:.1f}s): {msg}")

    show_pods()
    print()
    return ok


def cmd_reset():
    print(SEP2)
    print("  RESET — undeploy whatever is currently running")
    print(SEP2)
    current = get_current_split()
    if current is None:
        print("  Nothing deployed — nothing to do.")
        return
    print(f"  Detected: {current.upper()}")
    cmd_undeploy(current)


def cmd_cycle(fs: str, wait_s: int = 30):
    print(SEP2)
    print(f"  CYCLE TEST: deploy {fs.upper()} → wait {wait_s}s → undeploy")
    print(SEP2)

    ok = cmd_deploy(fs)
    if not ok:
        print("  Deploy failed — skipping undeploy")
        return

    print(f"\n  Waiting {wait_s}s before undeploying...")
    time.sleep(wait_s)

    cmd_undeploy(fs)


def usage():
    print(__doc__)
    sys.exit(0)


def main():
    args = sys.argv[1:]

    if not args or args[0] in ("-h", "--help", "help"):
        usage()

    cmd = args[0].lower()

    if cmd == "status":
        cmd_status()

    elif cmd == "reset":
        cmd_reset()

    elif cmd == "deploy":
        if len(args) < 2 or args[1].lower() not in VALID:
            print(f"Usage: python3 fs_test.py deploy <fs8|fs2|fs72>")
            sys.exit(1)
        cmd_deploy(args[1].lower())

    elif cmd == "undeploy":
        if len(args) < 2 or args[1].lower() not in VALID:
            print(f"Usage: python3 fs_test.py undeploy <fs8|fs2|fs72>")
            sys.exit(1)
        cmd_undeploy(args[1].lower())

    elif cmd == "cycle":
        if len(args) < 2 or args[1].lower() not in VALID:
            print(f"Usage: python3 fs_test.py cycle <fs8|fs2|fs72> [wait_seconds]")
            sys.exit(1)
        wait = int(args[2]) if len(args) > 2 else 30
        cmd_cycle(args[1].lower(), wait)

    else:
        print(f"Unknown command: {cmd}")
        usage()


if __name__ == "__main__":
    main()