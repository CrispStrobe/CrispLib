#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
import csv
from cowgol_replay import Module, ROOT, replay


def shared_cases():
    statements = []
    with (ROOT / "tests/vectors/search.tsv").open() as source:
        for index, row in enumerate(csv.DictReader(source, delimiter="\t")):
            values = [int(s) for s in row["values"].split(",") if s]
            data = f"vector{index}"
            if values:
                elements = ", ".join(map(str, values))
                statements.append(f"var {data}: int16[] := {{{elements}}};")
            pointer = f"&{data}[0]" if values else "0 as [int16]"
            key, position, found = (int(row[col]) for col in ("key", "position", "found"))
            statements.append(f"Check({pointer}, {len(values)}, {key}, 0, {position}, {found});")
    if not statements:
        raise ValueError("Missing search vectors")
    statements.append('print("shared vectors OK"); print_nl();')
    return "\n".join(statements) + "\n"


if __name__ == "__main__":
    replay(Module("crisp.search", ROOT / "c/core/search.c", ROOT / "tests/search-cowgol/lower-bound.cow",
                  "crisp/search.h", "cl_i16_lower_bound", b"lower_bound OK\nshared vectors OK\n",
                  shared_cases()), __file__)
