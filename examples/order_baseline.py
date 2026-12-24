"""Compare completed order_summary runs without exposing event data."""

import json

from scenario_file import fields, number, unique_object


OBSERVATIONS = ("http_status", "writes", "ledger_ok", "order_ok")
FIELD_CHECKS = ("order_identity_ok", "order_version_ok", "order_status_ok")


def load_baseline(path, attempts, *, field_checks=False):
    version = 2 if field_checks else 1
    extra = FIELD_CHECKS if field_checks else ()
    report = json.loads(path.read_text(encoding="utf-8"), object_pairs_hook=unique_object)
    fields(report, "summary", "version", "report", "status", "results", "error")
    rows = report["results"]
    if (number(report["version"], "version") != version or report["report"] != "order_summary"
            or report["error"] is not None or not isinstance(rows, list) or len(rows) != len(attempts)):
        raise ValueError(f"Expected a complete order_summary v{version}")

    passed = True
    for row, (label, _, http, writes, _) in zip(rows, attempts):
        fields(row, label, "scenario", "status", "expected_http_status", "expected_writes",
               *OBSERVATIONS, *extra)
        if field_checks:
            if (any(type(row[key]) is not bool for key in FIELD_CHECKS)
                    or row["order_ok"] != all(row[key] for key in FIELD_CHECKS)
                    or (not row["order_identity_ok"] and (row["order_version_ok"] or row["order_status_ok"]))):
                raise ValueError("Inconsistent order checks")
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


def changes(baseline, current, *, field_checks=False):
    keys = OBSERVATIONS + FIELD_CHECKS if field_checks else OBSERVATIONS
    return [
        {"scenario": new["scenario"], "field": key, "baseline": old[key], "current": new[key]}
        for old, new in zip(baseline, current, strict=True)
        for key in keys if old[key] != new[key]
    ]
