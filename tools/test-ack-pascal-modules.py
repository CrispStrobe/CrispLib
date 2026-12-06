#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Execute the nine native Pascal modules and compose them with the C tokenizer and INI reader in mixed applications."""
import os
from pathlib import Path
import subprocess
import tempfile

from ack_array_replay import BINDINGS, ROOT, arguments, runner_for


def exercise(args, target, mode, directory):
    machine = target.removesuffix('-wasm')
    flags = [args.ack / 'bin/ack', '-m' + machine, '-.p', '-I' + str(ROOT / 'include'),
             '-I' + str(ROOT / 'pascal/core'), '-I' + str(BINDINGS)]
    includes = {'standalone': ['bcd_decode.p.inc', 'crc16.p.inc', 'search.p.inc', 'sort.p.inc', 'prng.p.inc', 'hex.p.inc', 'q8.p.inc', 'base64.p.inc', 'base64encode.p.inc', 'crc8.p.inc', 'calendar.p.inc', 'gcd.p.inc', 'hexencode.p.inc', 'popcount16.p.inc', 'isqrt.p.inc', 'ceildiv.p.inc'],
                'mixed': ['bcd_decode.p.inc', 'crc16-external.p.inc', 'search-external.p.inc', 'sort.p.inc', 'prng-external.p.inc', 'hex.p.inc', 'json-external.p.inc', 'ini-external.p.inc', 'q8.p.inc', 'base64.p.inc', 'base64encode.p.inc', 'crc8.p.inc', 'calendar.p.inc', 'gcd.p.inc', 'hexencode.p.inc', 'popcount16.p.inc', 'isqrt.p.inc', 'ceildiv.p.inc'],
                'C-backed': ['crisplib-external.p.inc']}
    (directory / 'providers.p.inc').write_text(
        '{ Select the providers used in this application. }\n' + ''.join(f'#include "{filename}"\n' for filename in includes[mode]))
    if mode != 'C-backed':
        flags.append('-DCRISP_BCD_PASCAL')
    if mode != 'standalone':
        flags.append('-DCRISP_C_PARSERS')
    flags.append('-I' + str(directory))
    sources = [ROOT / 'tests/ack-pascal/modules.p']
    adapters = {'crc16': 'crc', 'search': 'search', 'sort': 'sort', 'prng': 'prng', 'hex': 'hex', 'json': 'json', 'ini': 'ini', 'q8': 'q8', 'base64': 'base64',
                'base64_encode': 'base64encode', 'crc8': 'crc8', 'calendar': 'calendar', 'gcd': 'gcd', 'hex_encode': 'hexencode', 'popcount16': 'popcount16', 'isqrt': 'isqrt', 'ceildiv': 'ceildiv', 'bcd_decode': 'bcddecode'}
    external = {'standalone': [], 'mixed': ['crc16', 'search', 'prng', 'json', 'ini'], 'C-backed': adapters}
    for module in external[mode]:
        sources.extend([BINDINGS / (adapters[module] + '_adapter.c'), ROOT / 'c/core' / (module + '.c')])
    image = directory / 'program'
    env = os.environ | {'ACKDIR': str(args.ack)}
    subprocess.run([*flags, '-o', image, *sources], cwd=directory, env=env, check=True, timeout=90)
    result = subprocess.run([*runner_for(args, target), image], cwd=directory, env=env,
                            capture_output=True, check=True, timeout=60)
    newline = b'\r\n' if target in ('cpm', 'msdos86') else b'\n'
    if result.stdout != b'PASCAL MODULES OK' + newline or result.stderr:
        raise ValueError(f'{target}: unexpected Pascal output {result}')
    count = len(includes['standalone']) if mode == 'standalone' else len(adapters)
    print(f'{target}: {mode} Pascal passed with {count} modules, {image.stat().st_size} bytes')


if __name__ == '__main__':
    args, targets = arguments(__doc__)
    for target in targets:
        for mode in ('standalone', 'C-backed', 'mixed'):
            with tempfile.TemporaryDirectory(prefix='crisplib-pascal-') as work:
                exercise(args, target, mode, Path(work))
