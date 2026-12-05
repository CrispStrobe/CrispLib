#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Compile and run the signed-i16 lower-bound fixtures for ACK language consumers."""
import csv
from ack_array_replay import BINDINGS, Module, ROOT, replay


FIXTURES = ROOT / 'tests/search-ack'


def literal(value, minimum):
    return minimum if value == -32768 else str(value)


def prepare_sources(work):
    with (ROOT / 'tests/vectors/search.tsv').open() as source:
        cases = list(csv.DictReader(source, delimiter='\t'))
    if not cases:
        raise ValueError('empty search vector set')
    statements, basic = [], []
    for row in cases:
        values = list(map(int, row['values'].split(','))) if row['values'] else []
        if len(values) > 16:
            raise ValueError(f"{row['name']}: fixture exceeds the ACK binding's 16-element block")
        key, pos, found = (int(row[field]) for field in ('key', 'position', 'found'))
        for i, value in enumerate(values):
            statements.append(f'items[{i}] := {literal(value, "minimum")};')
            basic.append(f'CLV%({i}) = {literal(value, "MN%")}')
        statements.append(f'Probe({len(values)}, {literal(key, "minimum")}, {pos}, {found}, 0);')
        basic.extend([f'CLN% = {len(values)}', f'CLK% = {literal(key, "MN%")}', 'GOSUB 8000',
                      'IF CLS% <> 0 THEN 900', f'IF CLP% <> {pos} THEN 900',
                      f'IF CLF% <> {found} THEN 900'])
    for ext, marker in [('p', '{ COMMON SEARCH VECTORS }'), ('mod', '(* COMMON SEARCH VECTORS *)')]:
        template = (FIXTURES / ('check.' + ext)).read_text()
        if template.count(marker) != 1:
            raise ValueError(f'missing vector insertion point in check.{ext}')
        (work / ('check.' + ext)).write_text(template.replace(marker, '\n'.join(statements)))
    basic.append('RETURN')
    block = '\n'.join(f'{10000 + n} {line}' for n, line in enumerate(basic))
    main = (FIXTURES / 'check.bas').read_text()
    routine = (BINDINGS / 'lower_bound.bas').read_text()
    for name, extra in [('check.bas', '6000 RETURN\n'), ('wide.bas', (FIXTURES / 'wide.bas').read_text())]:
        (work / name).write_text(main + extra + routine + block + '\n')
    return len(cases)


if __name__ == '__main__':
    replay(Module('crisp.search', ROOT / 'c/core/search.c', FIXTURES, 'CrispSearch.def',
                  'search_adapter.c', 'search_basic.c', b'cl_i16_lower_bound',
                  b'cl_i16_search_step', b'SEARCH OK'), prepare_sources, __file__)
