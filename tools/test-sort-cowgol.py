#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
import csv
from cowgol_replay import CombinedFixture, Module, ROOT, replay


def shared_cases():
    lines = []
    with (ROOT / "tests/vectors/sort.tsv").open() as source:
        for index, row in enumerate(csv.DictReader(source, delimiter="\t")):
            values = [int(v) for v in row["values"].split(",") if v]
            expected = [int(v) for v in row["expected"].split(",") if v]
            data = f"vector{index}"
            if values:
                lines.append(f"var {data}: int16[] := {{{', '.join(map(str, values))}}};")
            pointer = f"&{data}[0]" if values else "0 as [int16]"
            lines.append(f"Probe({pointer}, {len(values)}, {int(row['first'])}, {int(row['limit'])}, 0);")
            if len(expected) != len(values):
                raise ValueError(f"{row['name']}: expected a complete result array")
            for i, value in enumerate(expected):
                lines.append(f"if {data}[{i}] != {value} then ExitWithError(); end if;")
    if not lines:
        raise ValueError("missing sort vectors")
    lines.append('print("shared vectors OK"); print_nl();')
    return "\n".join(lines)


if __name__ == "__main__":
    combined = CombinedFixture(ROOT / "tests/sort-cowgol/combined.cow", b"combined OK\n",
                               ((ROOT / "c/core/crc16.c", "crisp/crc16.h"),
                                (ROOT / "c/core/search.c", "crisp/search.h")))
    replay(Module("crisp.sort", ROOT / "c/core/sort.c", ROOT / "tests/sort-cowgol/sort.cow",
                  "crisp/sort.h", "cl_sort_i16", b"sort OK\nshared vectors OK\n",
                  shared_cases()), __file__, combined=combined)
