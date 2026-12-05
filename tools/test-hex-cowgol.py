#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Execute the caller-buffer Cowgol decoder through Cgen and the direct EM ABIs."""
from cowgol_replay import CombinedFixture, Module, ROOT, replay
from hex_vectors import vectors


def shared_cases():
    statements = []
    for source, capacity, status, output in vectors():
        for name, data in [('source', source), ('expected', output)]:
            statements.extend(f'{name}[{i}] := {v};' for i, v in enumerate(data))
        statements.append(f'Probe({len(source)}, {capacity}, {status}, {len(output)});')
    statements.append('print("hex OK"); print_nl();')
    return '\n'.join(statements)


if __name__ == '__main__':
    fixtures = ROOT / 'tests/hex-cowgol'
    combined = CombinedFixture(fixtures / 'combined.cow', b'combined OK\n',
                               tuple((ROOT / f'c/core/{name}.c', f'crisp/{name}.h')
                                     for name in ('crc16', 'search', 'sort', 'prng')))
    replay(Module('crisp.hex', ROOT / 'c/core/hex.c', fixtures / 'hex.cow',
                  'crisp/hex.h', 'cl_hex_decode', b'hex OK\n', shared_cases()),
           __file__, combined=combined)
