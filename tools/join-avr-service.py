#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Join the ACK AVR application with the fixed flash window for its C service."""
from pathlib import Path
import sys


def data_records(path, lower, upper):
    records = []
    for line in path.read_text().splitlines():
        count = int(line[1:3], 16)
        address = int(line[3:7], 16)
        record_type = int(line[7:9], 16)
        if record_type == 1:
            break
        if record_type == 4 and count == 2 and int(line[9:13], 16) == 0:
            continue
        if record_type in (3, 5) and count == 4:
            continue
        if record_type != 0 or address < lower or address + count > upper:
            raise SystemExit(f"{path}: record outside AVR flash window: {line}")
        records.append(line)
    if not records:
        raise SystemExit(f"{path}: missing AVR image")
    return records


application, service = map(Path, sys.argv[1:])
records = data_records(application, 0, 0x7000) + data_records(service, 0x7000, 0x8000)
application.write_text("\n".join([*records, ":00000001FF", ""]))
