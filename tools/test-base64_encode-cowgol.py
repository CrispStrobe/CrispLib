#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Execute the caller-buffer Base64 encoder through Cgen and the direct EM ABIs."""
from cowgol_replay import CombinedFixture, Module, ROOT, replay
from hex_vectors import vectors


def shared_cases():
    statements = []
    for source, capacity, status, output in vectors('base64_encode.tsv'):
        for name, data in [('source', source), ('expected', output)]:
            statements.extend(f'{name}[{i}] := {v};' for i, v in enumerate(data))
        statements.append(f'Probe({len(source)}, {capacity}, {status}, {len(output)});')
    statements.append('print("encode OK"); print_nl();')
    return '\n'.join(statements)


if __name__ == '__main__':
    fixtures = ROOT / 'tests/base64_encode-cowgol'
    combined = CombinedFixture(fixtures / 'combined.cow', b'combined OK\n',
                               tuple((ROOT / f'c/core/{name}.c', f'crisp/{name}.h')
                                     for name in ('crc16', 'search', 'sort', 'prng', 'hex', 'json', 'ini', 'q8', 'base64')))
    replay(Module('crisp.base64_encode', ROOT / 'c/core/base64_encode.c', fixtures / 'encode.cow',
                  'crisp/base64_encode.h', 'cl_base64_encode', b'encode OK\n', shared_cases()),
           __file__, combined=combined)
