#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Compile the standalone population count with Pascal-P5 and produce browser replay cases."""
import argparse
import csv
import hashlib
import json
from pathlib import Path
import runpy

SDK = Path(__file__).resolve().parents[1]


def programs():
    provider = (SDK / "pascal/core/popcount16.p.inc").read_text()
    header = "program population(output);\n" + provider + "\nbegin\n"
    with (SDK / "tests/vectors/popcount16.tsv").open() as stream:
        rows = list(csv.DictReader(stream, delimiter="\t"))
    body = "".join(f"  writeln(clpopcount16({row['high']}, {row['low']}):1);\n" for row in rows)
    yield "vectors", header + body + "end.\n", "".join(row["expected"] + "\n" for row in rows)
    example = header + "  writeln(clpopcount16(41, 177):1)\nend.\n"
    yield "count", example, "7\n"
    yield "edited-count", example.replace("(41, 177)", "(41, 176)"), "6\n"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--ackdir", type=Path, required=True)
    parser.add_argument("--images", type=Path, required=True)
    parser.add_argument("--p5-tools", type=Path, required=True)
    parser.add_argument("--browser-cases", type=Path)
    args = parser.parse_args()
    tools = args.p5_tools.resolve()
    images = args.images.resolve()
    runner = args.ackdir.resolve() / "lib/ack/em_int"
    for filename, expected in runpy.run_path(str(tools / "build.py"))["IMAGE_HASHES"].items():
        if hashlib.sha256((images / filename).read_bytes()).hexdigest() != expected:
            raise ValueError("Unexpected Pascal-P5 image: " + filename)
    native = runpy.run_path(str(tools / "verify-native.py"))
    cases = []
    for name, source, output in programs():
        deck = native["compile_source"](runner, images, name + ".pas", source.encode("ascii"))
        native["check_output"](native["interpret"](runner, images, deck), output.encode("ascii"))
        digest = hashlib.sha256(deck).hexdigest()
        cases.append(dict(name=name, source=source, stdout=output, pcodeBytes=len(deck), pcodeSha256=digest))
        print(f"PASS {name}: {len(deck)} P-code bytes, SHA-256 {digest}")
    if args.browser_cases:
        args.browser_cases.write_text(json.dumps(cases, indent=2) + "\n")


if __name__ == "__main__":
    main()
