#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Run the tokenizer and a composed application through the Cowgol bindings."""
import csv
from cowgol_replay import CombinedFixture, Module, ROOT, replay


def cases():
    statements = []
    with (ROOT / 'tests/vectors/json.tsv').open() as source:
        for row in csv.DictReader(source, delimiter='\t'):
            data = bytes.fromhex(row['source_hex'])
            if len(data) <= 127:
                statements.extend(f'text[{i}] := {v};' for i, v in enumerate(data))
            statements.append(f'Probe({len(data)}, {int(row["capacity"])}, {int(row["result"])});')
    if not statements:
        raise ValueError('missing JSON tokenizer vectors')
    statements.append('print("json OK"); print_nl();')
    return '\n'.join(statements)


if __name__ == '__main__':
    fixtures = ROOT / 'tests/json-cowgol'
    combined = CombinedFixture(fixtures / 'combined.cow', b'combined OK\n',
                               tuple((ROOT / f'c/core/{name}.c', f'crisp/{name}.h')
                                     for name in ('crc16', 'search', 'sort', 'prng', 'hex')))
    replay(Module('crisp.json', ROOT / 'c/core/json.c', fixtures / 'json.cow',
                  'crisp/json.h', 'cl_json_tokens', b'json OK\n', cases()),
           __file__, combined=combined)
