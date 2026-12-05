#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Execute common signed-i16 sort vectors in Pascal, Modula-2 and ACK BASIC."""
import csv
from ack_array_replay import Module, ROOT, replay


FIXTURES = ROOT / 'tests/sort-ack'


def literal(value, minimum):
    return minimum if value == -32768 else str(value)


def prepare_sources(work):
    with (ROOT / 'tests/vectors/sort.tsv').open() as source:
        rows = list(csv.DictReader(source, delimiter='\t'))
    if not rows:
        raise ValueError('missing sort vectors')
    statements, basic = [], []
    for row in rows:
        values = [int(v) for v in row['values'].split(',') if v]
        expected = [int(v) for v in row['expected'].split(',') if v]
        if len(values) > 16 or len(expected) != len(values):
            raise ValueError(f"{row['name']}: expected a complete result for a block of up to 16")
        first, limit = int(row['first']), int(row['limit'])
        for i, value in enumerate(values):
            statements.append(f'items[{i}] := {literal(value, "minimum")};')
            basic.append(f'CLV%({i}) = {literal(value, "MN%")}')
        statements.append(f'Probe({len(values)}, {first}, {limit}, 0);')
        basic.extend([f'CLN% = {len(values)}', f'CLL% = {first}', f'CLH% = {limit}',
                      'GOSUB 8000', 'IF S% <> 0 THEN 900'])
        for i, value in enumerate(expected):
            statements.append(f'Expect({i}, {literal(value, "minimum")});')
            basic.append(f'IF CLV%({i}) <> {literal(value, "MN%")} THEN 900')
    for ext, marker in [('p', '{ SHARED CASES }'), ('mod', '(* SHARED CASES *)')]:
        template = (FIXTURES / ('check.' + ext)).read_text()
        if template.count(marker) != 1:
            raise ValueError(f'missing vector insertion point in check.{ext}')
        (work / ('check.' + ext)).write_text(template.replace(marker, '\n'.join(statements)))
    basic.append('RETURN')
    numbered = [f'{10000 + i} {line}' for i, line in enumerate(basic)]
    template = (FIXTURES / 'check.bas').read_text().splitlines()
    for name, wide in [('check.bas', ['6000 RETURN']), ('wide.bas', (FIXTURES / 'wide.bas').read_text().splitlines())]:
        lines = sorted(template + wide + numbered, key=lambda line: int(line.split()[0]))
        (work / name).write_text('\n'.join(lines) + '\n')
    return len(rows)


if __name__ == '__main__':
    replay(Module('crisp.sort', ROOT / 'c/core/sort.c', FIXTURES, 'CrispSort.def',
                  'sort_adapter.c', 'sort_adapter.c', b'cl_sort_i16', b'cl_sort_i16',
                  b'SORT OK'), prepare_sources, __file__)
