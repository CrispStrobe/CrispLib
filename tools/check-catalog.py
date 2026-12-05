#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Check that each integrated module names a real fixture and replay for each consumer."""
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
CONSUMERS = {"c", "pascal", "modula2", "ack-basic", "cowgol", "crispbasic",
             "crisplogo", "brickwright-javascript", "brickwright-python"}


def checked_file(path):
    resolved = (ROOT / path).resolve()
    if not resolved.is_relative_to(ROOT) or not resolved.is_file():
        raise ValueError(f"Missing SDK file {path!r}")


def check(module):
    rows = module["consumers"]
    if set(rows) != CONSUMERS:
        raise ValueError(f"{module['id']}: missing {sorted(CONSUMERS - rows.keys())}, "
                         f"unknown {sorted(rows.keys() - CONSUMERS)}")
    checked_file(module["source"])
    checked_file(Path(module["includeDirectory"]) / module["header"])
    for row in rows.values():
        checked_file(row["fixture"])
        checked_file(row["replay"])


if __name__ == "__main__":
    modules = sorted((ROOT / "abi/modules").glob("*.json"))
    if not modules:
        raise SystemExit("SDK catalog contains no integrated modules")
    for file in modules:
        check(json.loads(file.read_text()))
        print(f"{file.name}: fixtures and replay entries cover all {len(CONSUMERS)} consumers")
