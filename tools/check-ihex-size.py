#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Fail when an Intel HEX image reaches past the flash of its device."""

import argparse
from pathlib import Path


def end_address(text):
    end = base = 0
    for line in text.split():
        record = bytes.fromhex(line[1:])
        address, kind = int.from_bytes(record[1:3], "big"), record[3]
        if kind == 0 and record[0]:
            end = max(end, base + address + record[0])
        elif kind == 2:
            base = int.from_bytes(record[4:6], "big") << 4
        elif kind == 4:
            base = int.from_bytes(record[4:6], "big") << 16
    return end


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("image", type=Path)
    parser.add_argument("limit", type=int)
    args = parser.parse_args()
    end = end_address(args.image.read_text())
    if end > args.limit:
        raise SystemExit(f"{args.image}: ends at {end}, but the flash has {args.limit} bytes")


if __name__ == "__main__":
    main()
