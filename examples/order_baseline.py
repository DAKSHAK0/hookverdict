"""Compare completed order_summary v1 runs without exposing event data."""

import json

from scenario_file import fields, number, unique_object


OBSERVATIONS = ("http_status", "writes", "ledger_ok", "order_ok")


def load_baseline(path, attempts):
    report = json.loads(path.read_text(encoding="utf-8"), object_pairs_hook=unique_object)
    fields(report, "summary", "version", "report", "status", "results", "error")
    rows = report["results"]
    if (number(report["version"], "version") != 1 or report["report"] != "order_summary"
            or report["error"] is not None or not isinstance(rows, list) or len(rows) != len(attempts)):
        raise ValueError("Expected a complete order_summary v1")

    passed = True
    for row, (label, _, http, writes, _) in zip(rows, attempts):
        fields(row, label, "scenario", "status", "expected_http_status", "expected_writes", *OBSERVATIONS)
        if (row["scenario"] != label or number(row["expected_http_status"], label) != http
                or number(row["expected_writes"], label, 0) != writes
                or not 100 <= number(row["http_status"], label) <= 599
                or type(row["ledger_ok"]) is not bool or type(row["order_ok"]) is not bool):
            raise ValueError("Incompatible delivery")
        number(row["writes"], label, 0)
        ok = (row["http_status"] == http and row["writes"] == writes
              and row["ledger_ok"] and row["order_ok"])
        if row["status"] != ("pass" if ok else "assertion_failed"):
            raise ValueError("Inconsistent delivery verdict")
        passed = passed and ok
    if report["status"] != ("pass" if passed else "assertion_failed"):
        raise ValueError("Inconsistent summary verdict")
    return rows


def changes(baseline, current):
    return [
        {"scenario": new["scenario"], "field": key, "baseline": old[key], "current": new[key]}
        for old, new in zip(baseline, current, strict=True)
        for key in OBSERVATIONS if old[key] != new[key]
    ]
