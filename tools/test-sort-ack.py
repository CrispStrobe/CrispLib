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
    # Nonnegative ordering of count/first/limit is insufficient when a signed
    # subtraction wraps on an 8080. Check both extremes and untouched values.
    invalid = [(0, 0, -32768), (2, 1, -32768), (2, -32768, 1),
               (-32768, 0, 1), (2, 32767, 1), (2, 0, 32767),
               (32767, 0, 1), (2, 32767, -32768)]
    statements.extend(['items[0] := 3;', 'items[1] := -4;'])
    basic.extend(['CLV%(0) = 3', 'CLV%(1) = -4'])
    for triple in invalid:
        inputs = [literal(value, 'minimum') for value in triple]
        statements.append(f'Probe({", ".join(inputs)}, 1);')
        statements.extend(['Expect(0, 3);', 'Expect(1, -4);'])
        basic.extend(f'{var} = {literal(value, "MN%")}' for var, value in
                     zip(('CLN%', 'CLL%', 'CLH%'), triple))
        basic.extend(['GOSUB 8000', 'IF S% <> 1 THEN 900',
                      'IF CLV%(0) <> 3 THEN 900', 'IF CLV%(1) <> -4 THEN 900'])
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
