"""Check HookVerdict JSON from a separate process, including deliberate failures."""

import json
from pathlib import Path
import subprocess
import sys


ROOT = Path(__file__).resolve().parents[1]


def run_report(*args, storage_fault=False):
    command = [sys.executable, "lab.py"]
    if storage_fault:
        # Only this child uses a regular file as its temporary directory.
        command = [sys.executable, "-c", (
            "import runpy, tempfile; tempfile.tempdir = 'lab.py'; "
            "runpy.run_path('lab.py', run_name='__main__')"
        )]
    process = subprocess.run(
        [*command, "--json", *args], cwd=ROOT, capture_output=True, text=True, timeout=15,
    )
    # Nonzero exits can carry valid reports. Check both channels of information.
    try:
        report = json.loads(process.stdout)
    except json.JSONDecodeError as exc:
        raise SystemExit(f"Invalid JSON from lab.py (exit {process.returncode}): {exc}") from exc
    return process.returncode, report


def verify(status, code, *args, storage_fault=False):
    exit_code, report = run_report(*args, storage_fault=storage_fault)
    if (report["version"], report["status"], exit_code) != (1, status, code):
        raise SystemExit(f"Expected {status} and exit {code}, got exit {exit_code} and {report}")
    print(f"{status} exit={exit_code}")
    return report


def main():
    sample = ("--file", "examples/return.json")
    expected = [{"order_id": "demo-42", "version": 3, "status": "returned"}]
    stale = [{"order_id": "demo-42", "version": 2, "status": "shipped"}]
    for fixture, status, code, rows in [
        ("correct", "pass", 0, expected),
        ("buggy", "assertion_failed", 1, stale),
    ]:
        report = verify(status, code, *sample, "--fixture", fixture)
        case, = report["results"]
        if (report["fixture"], case["scenario"]) != (fixture, "custom"):
            raise SystemExit(f"Wrong fixture or scenario: {report}")
        if case["status"] != status or case["expected"] != expected or case["committed"] != rows:
            raise SystemExit(f"Unexpected {fixture} outcome: {case}")

    report = verify("runtime_error", 1, "--scenario", "lost-ack", storage_fault=True)
    case, = report["results"]
    if (report["fixture"], case["scenario"]) != ("correct", "lost-ack"):
        raise SystemExit(f"Wrong fixture or scenario: {report}")
    if (case["status"] != "runtime_error" or case["committed"] is not None
            or case["expected"] != [{"order_id": "order-1", "version": 1, "status": "created"}]
            or case["error"]["type"] != "NotADirectoryError"):
        raise SystemExit(f"Unexpected storage failure: {case}")

    invalid = verify("input_error", 2, "--scenario", "unknown")
    if invalid["results"] != [] or invalid["error"]["type"] != "InputError":
        raise SystemExit(f"Unexpected input failure: {invalid}")


if __name__ == "__main__":
    main()
