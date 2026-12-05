#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Run the shared tokenizer vectors through three actual ACK language ABIs."""
import csv
from ack_array_replay import Module, ROOT, replay

FIXTURES = ROOT / 'tests/json-ack'


def vectors():
    with (ROOT / 'tests/vectors/json.tsv').open() as source:
        cases = [(bytes.fromhex(row['source_hex']), int(row['capacity']), int(row['result']))
                 for row in csv.DictReader(source, delimiter='\t')]
    if not cases:
        raise ValueError('missing JSON tokenizer vectors')
    return cases


def prepare_sources(work):
    cases = vectors()
    for ext, start, marker in [('p', 1, '{ SHARED CASES }'), ('mod', 0, '(* SHARED CASES *)')]:
        lines = []
        for source, capacity, expected in cases:
            if len(source) <= 127:
                lines.extend(f'src[{i}] := CHR({b});' for i, b in enumerate(source, start))
            lines.append(f'Probe({len(source)}, {capacity}, {expected});')
        template = (FIXTURES / ('check.' + ext)).read_text()
        if template.count(marker) != 1:
            raise ValueError(f'missing vector insertion point in check.{ext}')
        (work / ('check.' + ext)).write_text(template.replace(marker, '\n'.join(lines)))

    data = []
    for source, capacity, expected in cases:
        data.append(f'{len(source)},{capacity},{expected}')
        if len(source) <= 127:
            data.extend(','.join(map(str, source[i:i + 16])) for i in range(0, len(source), 16))
    data.append('-999,0,0')
    numbered = ''.join(f'{10000+i} DATA {row}\n' for i, row in enumerate(data))
    template = (FIXTURES / 'check.bas').read_text()
    (work / 'check.bas').write_text(template + '6000 RETURN\n' + numbered)
    wide = ('6000 A%(0)=32767\n6005 A%(0)=A%(0)+A%(0)+93\n'
            '6010 CALL clbjson(A%(0),N%,C%,R%)\n6020 IF R% <> -1 THEN 900\n6030 RETURN\n')
    (work / 'wide.bas').write_text(template + wide + numbered)
    return len(cases)


if __name__ == '__main__':
    replay(Module('crisp.json', ROOT / 'c/core/json.c', FIXTURES, 'CrispJSON.def',
                  'json_adapter.c', 'json_adapter.c', b'cl_json_tokens', b'cl_json_tokens',
                  b'JSON OK', standalone_pascal=False), prepare_sources, __file__)
