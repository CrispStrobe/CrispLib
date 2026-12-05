# SPDX-License-Identifier: MIT
"""Link a direct C caller with and without a module, execute both and report image bytes."""
import os
from pathlib import Path
import subprocess
import tempfile

from ack_array_replay import ROOT, arguments, runner_for


def measure(args, target, work, name, fixture, baseline_output, linked_output, missing_symbol=None):
    machine = target.removesuffix('-wasm')
    env = os.environ | {'ACKDIR': str(args.ack)}
    flags = [args.ack / 'bin/ack', '-m' + machine, '-I' + str(ROOT / 'include')]
    source = ROOT / 'c/core' / (name + '.c')

    def build(command):
        subprocess.run(command, cwd=work, env=env, check=True, timeout=90)

    em = machine in ('em22', 'em44')
    obj = name + ('.m' if em else '.o')
    # em_ass extracts only referenced members when em_opt supplies the LIB message.
    library_flags = ['-O', '-LIB'] if em else []
    archive = work / ('lib' + name + '.a')
    build([*flags, *library_flags, '-c.' + obj.split('.')[-1], '-o', obj, source])
    build([args.ack / 'bin/aal', 'qc', archive, obj])
    if missing_symbol:
        missing = subprocess.run([*flags, '-DWITH_' + name.upper(), '-o', 'missing.out', fixture],
                                 cwd=work, env=env, capture_output=True, timeout=90)
        if not missing.returncode or missing_symbol not in missing.stdout + missing.stderr:
            raise ValueError(f'{target}: expected missing provider symbol {missing_symbol!r}')
    sizes = []
    for mode in ('baseline', 'unused', name):
        image = work / mode
        options = ['-DWITH_' + name.upper()] if mode == name else []
        libraries = [archive] if mode != 'baseline' else []
        build([*flags, *options, '-o', image, fixture, *libraries])
        result = subprocess.run([*runner_for(args, target), image], cwd=work, env=env,
                                capture_output=True, check=True, timeout=60)
        expected = linked_output if mode == name else baseline_output
        newline = b'\r\n' if target in ('msdos86', 'cpm') else b'\n'
        if result.stdout != expected + newline or result.stderr:
            raise ValueError(f'{target} {mode}: unexpected guest output {result}')
        sizes.append(image.stat().st_size)
    baseline, unused, included = sizes
    if (work / 'baseline').read_bytes() != (work / 'unused').read_bytes():
        raise ValueError(f'{target}: unused archive changed the linked image')
    print(f'{target:10} {baseline:8} {unused:8} {included:8} {included - baseline:+7}')


def measure_targets(name, fixture, baseline_output, linked_output, *, missing_symbol=None):
    args, targets = arguments(f'Measure {name} archive extraction in executed ACK images.')
    print(f'target     baseline   unused   {name:>6}   delta (bytes)')
    for target in targets:
        with tempfile.TemporaryDirectory(prefix='crisplib-ack-size-') as directory:
            measure(args, target, Path(directory), name, fixture, baseline_output, linked_output, missing_symbol)
