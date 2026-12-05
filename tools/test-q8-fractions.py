#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Check every fractional-byte pair, with both signs, on real ACK Pascal runtimes."""
import os
from pathlib import Path
import subprocess
import tempfile

from ack_array_replay import BINDINGS, ROOT, arguments, runner_for


def main():
    args, targets = arguments(__doc__)
    env = os.environ | {'ACKDIR': str(args.ack)}
    for target in targets:
        if target not in ('em22', 'em44'):
            raise SystemExit('This extended oracle is qualified on native EM22 and EM44')
        for provider, extra in [('Pascal', ['-DCRISP_PASCAL_ONLY']),
                                ('C', [BINDINGS / 'q8_adapter.c', ROOT / 'c/core/q8.c'])]:
            with tempfile.TemporaryDirectory() as tmp:
                image = Path(tmp) / 'check'
                subprocess.run([args.ack / 'bin/ack', '-m' + target, '-.p',
                                '-I' + str(ROOT / 'include'), '-I' + str(BINDINGS),
                                '-I' + str(ROOT / 'pascal/core'), '-o', image,
                                ROOT / 'tests/q8-ack/fractions.p', *extra],
                               env=env, cwd=tmp, check=True, timeout=90)
                result = subprocess.run([*runner_for(args, target), image], capture_output=True,
                                        env=env, cwd=tmp, check=True, timeout=180)
                if result.stdout != b'Q8 FRACTIONS OK\n' or result.stderr:
                    raise ValueError(f'{target}/{provider}: {result.stdout!r} {result.stderr!r}')
                print(f'{target}/{provider}: 262,144 signed products matched', flush=True)


if __name__ == '__main__':
    main()
