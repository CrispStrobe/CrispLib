#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Check all 65,536 words with both Pascal providers on native ACK EM."""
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
                                ('C', [BINDINGS / 'popcount16_adapter.c', ROOT / 'c/core/popcount16.c'])]:
            with tempfile.TemporaryDirectory() as tmp:
                image = Path(tmp) / 'check'
                subprocess.run([args.ack / 'bin/ack', '-m' + target, '-.p',
                                '-I' + str(ROOT / 'include'), '-I' + str(BINDINGS),
                                '-I' + str(ROOT / 'pascal/core'), '-o', image,
                                ROOT / 'tests/popcount16-ack/domain.p', *extra],
                               env=env, cwd=tmp, check=True, timeout=90)
                result = subprocess.run([*runner_for(args, target), image], capture_output=True,
                                        env=env, cwd=tmp, check=True, timeout=180)
                if result.stdout != b'DOMAIN OK\n' or result.stderr:
                    raise ValueError(f'{target}/{provider}: {result.stdout!r} {result.stderr!r}')
                print(f'{target}/{provider}: 65,536 population counts matched', flush=True)


if __name__ == '__main__':
    main()
