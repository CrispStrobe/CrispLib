#!/usr/bin/env python3
"""Repeat the press and release cycle of a qualified GPIO lesson."""
# SPDX-License-Identifier: MIT
import argparse
from pathlib import Path
import re


def marker(lines, pattern, source):
    matches = [(index, match) for index, line in enumerate(lines)
               if (match := re.fullmatch(pattern, line.strip(), re.IGNORECASE))]
    if len(matches) != 1:
        raise ValueError(f"{source}: expected one marker matching {pattern}, found {len(matches)}")
    return matches[0]


def repeat_cycle(source):
    lines = source.read_text().splitlines()
    if source.suffix == ".bas":
        first, start = marker(lines, r'(\d+) (?:PRINT "PRESS"|PHASE%=1: CALL clbstep\(PHASE%\))', source)
        last, finish = marker(lines, r'(\d+) (?:PRINT "GPIO OK"|STATUS%=0: CALL clbreport\(STATUS%\))', source)
        if first >= last:
            raise ValueError(f"{source}: the cycle must end after it starts")
        lines[last] = f"{finish[1]} GOTO {start[1]}"
    else:
        first_pattern, last_pattern, begin, end, indent = {
            ".lgo": (r'print "PRESS', r'print "GPIO-OK', "  forever [", "  ]", "  "),
            ".cow": (r'(?:bw_print_text\("PRESS"\);|print\("PRESS"\); print_nl\(\);)',
                     r'(?:bw_print_text\("GPIO OK"\);|print\("GPIO OK"\); print_nl\(\);)',
                     "loop", "end loop;", "    "),
            ".p": (r"(?:writeln\('PRESS'\)|ClStep\(1\)|ClGpioReport\(2\));",
                   r"(?:writeln\('GPIO OK'\)|ClReport\(0\)|ClGpioReport\(0\));",
                   "  while true do begin", "  end;", "  "),
        }[source.suffix]
        first, _ = marker(lines, first_pattern, source)
        last, _ = marker(lines, last_pattern, source)
        if first >= last:
            raise ValueError(f"{source}: the cycle must end after it starts")
        lines[first:last + 1] = [begin, *(indent + line for line in lines[first:last]), end]
    return "\n".join(lines) + "\n"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path, help="directory with the board's five gpio examples")
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    for suffix in (".bas", "-ack.bas", ".lgo", ".cow", ".p"):
        source = args.source / ("gpio" + suffix)
        (args.output / ("button-led" + suffix)).write_text(repeat_cycle(source))


if __name__ == "__main__":
    main()
