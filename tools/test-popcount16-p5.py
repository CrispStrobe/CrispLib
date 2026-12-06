#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Compile the standalone population count with Pascal-P5 and produce browser replay cases."""
import csv
from pathlib import Path
from p5_replay import replay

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


if __name__ == "__main__":
    replay(programs)
