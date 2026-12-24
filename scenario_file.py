"""Strict schema for a local, single-order JSON replay."""

import json
from pathlib import Path
import re

from order_service import Event


def fields(value, path, *keys):
    if not isinstance(value, dict) or set(value) != set(keys):
        raise ValueError(f"{path} requires exactly {', '.join(keys)}")


def label(value, path):
    if not isinstance(value, str) or not re.fullmatch(r"[a-zA-Z0-9_.-]{1,64}", value):
        raise ValueError(f"{path} requires 1-64 ASCII letters, digits or ._-")
    return value


def number(value, path, minimum=1):
    if type(value) is not int or not minimum <= value < 2**63:
        raise ValueError(f"{path} requires an integer in [{minimum}, {2**63 - 1}]")
    return value


def unique_object(pairs):
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("duplicate JSON key")
    return result


def load_case(path: Path):
    data = json.loads(path.read_text(encoding="utf-8"), object_pairs_hook=unique_object)
    fields(data, "scenario", "order_id", "deliveries", "expected")
    order = label(data["order_id"], "order_id")
    expected = data["expected"]
    fields(expected, "expected", "version", "status")
    outcome = (order, number(expected["version"], "expected.version"),
               label(expected["status"], "expected.status"))
    items = data["deliveries"]
    if not isinstance(items, list) or not items:
        raise ValueError("deliveries requires a nonempty array")

    deliveries = []
    events = {}
    versions = {}
    for index, item in enumerate(items):
        key = f"deliveries[{index}]"
        fields(item, key, "at", "id", "version", "status")
        second = number(item["at"], key + ".at", 0)
        event_id = label(item["id"], key + ".id")
        version = number(item["version"], key + ".version")
        status = label(item["status"], key + ".status")
        event = Event(event_id, order, version, status)
        if events.setdefault(event_id, event) != event:
            raise ValueError(f"{key}.id reused for a different snapshot")
        if versions.setdefault(version, status) != status:
            raise ValueError(f"{key}.status conflicts with earlier version data")
        deliveries.append((second, event))
    return tuple(deliveries), outcome
