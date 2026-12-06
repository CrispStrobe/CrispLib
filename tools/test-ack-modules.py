#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Execute multi-module applications in ACK C, Modula-2 and BASIC."""
import os
from pathlib import Path
import shutil
import subprocess
import tempfile

from ack_array_replay import BINDINGS, ROOT, arguments, runner_for


def exercise(args, target, fixture, expected, work):
    ext = fixture.suffix[1:]
    program = work / fixture.name
    adapters = [BINDINGS / 'crc_adapter.c', BINDINGS / 'sort_adapter.c', BINDINGS / 'prng_adapter.c',
                BINDINGS / 'hex_adapter.c', BINDINGS / 'json_adapter.c', BINDINGS / 'ini_adapter.c', BINDINGS / 'q8_adapter.c', BINDINGS / 'base64_adapter.c',
                BINDINGS / 'base64encode_adapter.c', BINDINGS / 'crc8_adapter.c', BINDINGS / 'hexencode_adapter.c', BINDINGS / 'popcount16_adapter.c', BINDINGS / 'isqrt_adapter.c', BINDINGS / 'bcddecode_adapter.c']
    if ext == 'mod':
        for name in ('CrispTypes', 'CrispCRC', 'CrispSearch', 'CrispSort', 'CrispPRNG', 'CrispHex', 'CrispJSON', 'CrispINI', 'CrispQ8', 'CrispBase64', 'CrispB64Enc', 'CrispCRC8', 'CrispCalendar', 'CrispGCD', 'CrispHexEnc', 'CrispPop16', 'CrispISqrt', 'CrispCeilDiv', 'CrispBCD'):
            shutil.copy(BINDINGS / (name + '.def'), work)
        shutil.copy(fixture, program)
        adapters.append(BINDINGS / 'search_adapter.c')
    elif ext == 'bas':
        program.write_text(fixture.read_text() + (BINDINGS / 'lower_bound.bas').read_text())
        adapters.append(BINDINGS / 'search_basic.c')
    else:
        shutil.copy(fixture, program)
        adapters = []
    image = work / 'program'
    env = os.environ | {'ACKDIR': str(args.ack)}
    sources = [ROOT / 'c/core' / (module + '.c') for module in ('crc16', 'search', 'sort', 'prng', 'hex', 'json', 'ini', 'q8', 'base64', 'base64_encode', 'crc8', 'calendar', 'gcd', 'hex_encode', 'popcount16', 'isqrt', 'ceildiv')]
    if ext in ('mod', 'bas'):
        sources.append(ROOT / 'c/core/bcd_decode.c')
        adapters.append(BINDINGS / 'calendar_adapter.c')
        adapters.extend([BINDINGS / 'gcd_adapter.c', BINDINGS / 'ceildiv_adapter.c'])
    command = [args.ack / 'bin/ack', '-m' + target.removesuffix('-wasm'), '-.' + ext,
               '-I' + str(ROOT / 'include'), '-I' + str(BINDINGS), '-o', image,
               program, *adapters, *sources]
    subprocess.run(command, cwd=work, env=env, check=True, timeout=90)
    result = subprocess.run([*runner_for(args, target), image], cwd=work, env=env,
                            capture_output=True, check=True, timeout=60)
    newline = b'\r\n' if target in ('cpm', 'msdos86') else b'\n'
    if result.stdout != (expected + newline if expected else b'') or result.stderr:
        raise ValueError(f'{target}/{ext}: unexpected guest output {result}')
    print(f'{target}: {fixture.relative_to(ROOT)} passed, {image.stat().st_size} bytes')


if __name__ == '__main__':
    args, targets = arguments(__doc__)
    fixtures = (
        ('tests/ack-modules/all.c', b'C MODULES OK'),
        ('tests/ack-modules/all.mod', b'M2 MODULES OK'),
        ('tests/ack-modules/all.bas', b'BASIC MODULES OK'),
        ('tests/popcount16-c/combined.c', b''),
        ('tests/isqrt-c/combined.c', b''),
    )
    for target in targets:
        for path, expected in fixtures:
            with tempfile.TemporaryDirectory(prefix='crisplib-ack-modules-') as work:
                exercise(args, target, ROOT / path, expected, Path(work))
