#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Link a direct C caller with and without sort, execute both and report image bytes."""
import os
from pathlib import Path
import subprocess
import tempfile

from ack_array_replay import ROOT, arguments, runner_for


def measure(args, target, work):
    machine = target.removesuffix('-wasm')
    env = os.environ | {'ACKDIR': str(args.ack)}
    flags = [args.ack / 'bin/ack', '-m' + machine, '-I' + str(ROOT / 'include')]
    fixture = ROOT / 'tests/sort-ack/size.c'
    source = ROOT / 'c/core/sort.c'

    def build(command):
        subprocess.run(command, cwd=work, env=env, check=True, timeout=90)

    em = machine in ('em22', 'em44')
    obj = 'sort.m' if em else 'sort.o'
    # em_ass extracts only referenced members when em_opt supplies the LIB message.
    library_flags = ['-O', '-LIB'] if em else []
    archive = work / 'libsort.a'
    build([*flags, *library_flags, '-c.' + obj.split('.')[-1], '-o', obj, source])
    build([args.ack / 'bin/aal', 'qc', archive, obj])
    sizes = []
    for mode in ('baseline', 'unused', 'sort'):
        image = work / mode
        options = ['-DWITH_SORT'] if mode == 'sort' else []
        libraries = [archive] if mode != 'baseline' else []
        build([*flags, *options, '-o', image, fixture, *libraries])
        result = subprocess.run([*runner_for(args, target), image], cwd=work, env=env,
                                capture_output=True, check=True, timeout=60)
        expected = b'002a8000ffff00007fff7ffffff9' if mode == 'sort' else b'002a7fff00008000ffff7ffffff9'
        newline = b'\r\n' if target in ('msdos86', 'cpm') else b'\n'
        if result.stdout != expected + newline or result.stderr:
            raise ValueError(f'{target} {mode}: unexpected guest output {result}')
        sizes.append(image.stat().st_size)
    baseline, unused, included = sizes
    if (work / 'baseline').read_bytes() != (work / 'unused').read_bytes():
        raise ValueError(f'{target}: unused archive changed the linked image')
    print(f'{target:10} {baseline:8} {unused:8} {included:8} {included - baseline:+7}')


if __name__ == '__main__':
    args, targets = arguments(__doc__)
    print('target     baseline   unused     sort   delta (bytes)')
    for target in targets:
        with tempfile.TemporaryDirectory(prefix='crisplib-ack-size-') as directory:
            measure(args, target, Path(directory))
