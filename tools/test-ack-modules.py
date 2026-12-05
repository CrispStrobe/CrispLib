#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Execute combined applications in ACK C, Modula-2 and BASIC."""
import os
from pathlib import Path
import shutil
import subprocess
import tempfile

from ack_array_replay import BINDINGS, ROOT, arguments, runner_for


def exercise(args, target, ext, work):
    fixture = ROOT / ('tests/ack-modules/all.' + ext)
    program = work / fixture.name
    adapters = [BINDINGS / 'crc_adapter.c', BINDINGS / 'sort_adapter.c', BINDINGS / 'prng_adapter.c',
                BINDINGS / 'hex_adapter.c', BINDINGS / 'json_adapter.c', BINDINGS / 'ini_adapter.c', BINDINGS / 'q8_adapter.c', BINDINGS / 'base64_adapter.c',
                BINDINGS / 'base64encode_adapter.c', BINDINGS / 'crc8_adapter.c', BINDINGS / 'hexencode_adapter.c']
    if ext == 'mod':
        for name in ('CrispTypes', 'CrispCRC', 'CrispSearch', 'CrispSort', 'CrispPRNG', 'CrispHex', 'CrispJSON', 'CrispINI', 'CrispQ8', 'CrispBase64', 'CrispB64Enc', 'CrispCRC8', 'CrispCalendar', 'CrispGCD', 'CrispHexEnc'):
            shutil.copy(BINDINGS / (name + '.def'), work)
        shutil.copy(fixture, program)
        adapters.append(BINDINGS / 'search_adapter.c')
        expected = b'M2 MODULES OK'
    elif ext == 'bas':
        program.write_text(fixture.read_text() + (BINDINGS / 'lower_bound.bas').read_text())
        adapters.append(BINDINGS / 'search_basic.c')
        expected = b'BASIC MODULES OK'
    else:
        shutil.copy(fixture, program)
        adapters = []
        expected = b'C MODULES OK'
    image = work / 'program'
    env = os.environ | {'ACKDIR': str(args.ack)}
    sources = [ROOT / 'c/core' / (module + '.c') for module in ('crc16', 'search', 'sort', 'prng', 'hex', 'json', 'ini', 'q8', 'base64', 'base64_encode', 'crc8', 'calendar', 'gcd', 'hex_encode')]
    if ext in ('mod', 'bas'):
        adapters.append(BINDINGS / 'calendar_adapter.c')
        adapters.append(BINDINGS / 'gcd_adapter.c')
    command = [args.ack / 'bin/ack', '-m' + target.removesuffix('-wasm'), '-.' + ext,
               '-I' + str(ROOT / 'include'), '-I' + str(BINDINGS), '-o', image,
               program, *adapters, *sources]
    subprocess.run(command, cwd=work, env=env, check=True, timeout=90)
    result = subprocess.run([*runner_for(args, target), image], cwd=work, env=env,
                            capture_output=True, check=True, timeout=60)
    newline = b'\r\n' if target in ('cpm', 'msdos86') else b'\n'
    if result.stdout != expected + newline or result.stderr:
        raise ValueError(f'{target}/{ext}: unexpected guest output {result}')
    print(f'{target}: {ext} combined modules passed, {image.stat().st_size} bytes')


if __name__ == '__main__':
    args, targets = arguments(__doc__)
    for target in targets:
        for ext in ('c', 'mod', 'bas'):
            with tempfile.TemporaryDirectory(prefix='crisplib-ack-modules-') as work:
                exercise(args, target, ext, Path(work))
