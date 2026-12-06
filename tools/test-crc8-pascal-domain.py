#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Compare every Pascal byte transition on native EM with polynomial division."""
import os
from pathlib import Path
import runpy
import subprocess
import tempfile

from ack_array_replay import BINDINGS, ROOT, arguments, runner_for


def main():
    args, targets = arguments(__doc__)
    env = os.environ | {'ACKDIR': str(args.ack)}
    remainder = runpy.run_path(str(ROOT / 'tools/test-crc8-core.py'))['remainder']
    expected = [remainder(state, octet) for state in range(256) for octet in range(256)]
    for target in targets:
        if target not in ('em22', 'em44'):
            raise SystemExit('Select the native EM22 or EM44 interpreter')
        for name, provider in [('Pascal', ['-DCRISP_PASCAL_ONLY']),
                               ('C', [BINDINGS / 'crc8_adapter.c', ROOT / 'c/core/crc8.c'])]:
            with tempfile.TemporaryDirectory() as tmp:
                exe = Path(tmp) / 'transitions'
                subprocess.run([args.ack / 'bin/ack', '-m' + target, '-.p',
                                '-I' + str(BINDINGS), '-I' + str(ROOT / 'include'),
                                '-I' + str(ROOT / 'pascal/core'), '-o', exe,
                                ROOT / 'tests/crc8-ack/domain.p', *provider],
                               cwd=tmp, check=True, timeout=90, env=env)
                result = subprocess.run([*runner_for(args, target), exe], cwd=tmp,
                                        capture_output=True, check=True, timeout=180)
                if result.stderr or [int(n) for n in result.stdout.splitlines()] != expected:
                    raise ValueError(f'{target}/{name}: transition table differs from long division')
                print(f'{target}/{name}: all 65,536 byte transitions matched', flush=True)


if __name__ == '__main__':
    main()
