#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Check all signed 16-bit inputs on actual ACK targets using an addition-only oracle."""
import os
from pathlib import Path
import subprocess
import tempfile

from ack_array_replay import BINDINGS, ROOT, arguments, runner_for


def main():
    args, targets = arguments(__doc__)
    # The bounded browser and DOS fixtures use smaller per-run instruction budgets.
    if any(target not in ('em22', 'em44', 'linux386', 'cpm') for target in targets):
        raise SystemExit('The exhaustive replay supports em22, em44, linux386 and cpm')
    env = os.environ | {'ACKDIR': str(args.ack)}
    with tempfile.TemporaryDirectory(prefix='crisplib-prng-domain-') as tmp:
        for target in targets:
            for provider, sources in [
                    ('pascal', ['-DCRISP_PASCAL_ONLY']),
                    ('c', [BINDINGS / 'prng_adapter.c', ROOT / 'c/core/prng.c'])]:
                work = Path(tmp) / target / provider
                work.mkdir(parents=True)
                image = work / 'check'
                subprocess.run([args.ack / 'bin/ack', '-m' + target.removesuffix('-wasm'),
                                '-.p', '-I' + str(ROOT / 'include'), '-I' + str(BINDINGS),
                                '-I' + str(ROOT / 'pascal/core'), '-o', image,
                                ROOT / 'tests/prng-domain/domain.p', *sources],
                               cwd=work, env=env, check=True, timeout=90)
                run = subprocess.run([*runner_for(args, target), image], capture_output=True,
                                     cwd=work, env=env, timeout=180, check=True)
                if run.stdout.splitlines() != [b'PRNG DOMAIN OK'] or run.stderr:
                    raise ValueError(f'{target}/{provider}: {run.stdout!r} {run.stderr!r}')
                print(f'{target}/{provider}: all 65,536 inputs matched', flush=True)


if __name__ == '__main__':
    main()
