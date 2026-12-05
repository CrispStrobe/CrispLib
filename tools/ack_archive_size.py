# SPDX-License-Identifier: MIT
"""Link a direct C caller with and without a module, execute both and report image bytes."""
import os
from pathlib import Path
import subprocess
import tempfile

from ack_array_replay import ROOT, arguments, runner_for


def measure(args, target, work, name, fixture, baseline_output, linked_output,
            missing_symbol=None, companion=None):
    machine = target.removesuffix('-wasm')
    env = os.environ | {'ACKDIR': str(args.ack)}
    flags = [args.ack / 'bin/ack', '-m' + machine, '-I' + str(ROOT / 'include')]

    def build(command):
        subprocess.run(command, cwd=work, env=env, check=True, timeout=90)

    def compile_member(module):
        em = machine in ('em22', 'em44')
        suffix = 'm' if em else 'o'
        obj = module + '.' + suffix
        # em_ass extracts referenced members when em_opt supplies the LIB message.
        library_flags = ['-O', '-LIB'] if em else []
        build([*flags, *library_flags, '-c.' + suffix, '-o', obj, ROOT / 'c/core' / (module + '.c')])
        return obj

    def make_archive(label, *members):
        library = work / ('lib' + label + '.a')
        build([args.ack / 'bin/aal', 'qc', library, *members])
        return library

    def check_guest(image, expected):
        result = subprocess.run([*runner_for(args, target), image], cwd=work, env=env,
                                capture_output=True, check=True, timeout=60)
        newline = b'\r\n' if target in ('msdos86', 'cpm') else b'\n'
        if result.stdout != expected + newline or result.stderr:
            raise ValueError(f'{target} {image.name}: unexpected guest output {result}')

    obj = compile_member(name)
    archive = make_archive(name, obj)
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
        check_guest(image, linked_output if mode == name else baseline_output)
        sizes.append(image.stat().st_size)
    baseline, unused, included = sizes
    if (work / 'baseline').read_bytes() != (work / 'unused').read_bytes():
        raise ValueError(f'{target}: unused archive changed the linked image')
    print(f'{target:10} {baseline:8} {unused:8} {included:8} {included - baseline:+7}')

    if companion:
        other, other_fixture, other_output = companion
        other_obj = compile_member(other)
        other_archive = make_archive(other, other_obj)
        both = make_archive('combined', obj, other_obj)
        other_image = work / other
        build([*flags, '-DWITH_' + other.upper(), '-o', other_image, other_fixture, other_archive])
        check_guest(other_image, other_output)
        for module, caller in ((name, fixture), (other, other_fixture)):
            combined_image = work / (module + '-combined')
            build([*flags, '-DWITH_' + module.upper(), '-o', combined_image, caller, both])
            if combined_image.read_bytes() != (work / module).read_bytes():
                raise ValueError(f'{target}: the unused companion changed the {module}-only image')
        print(f'{target}: {name}-only and {other}-only callers match with the two-member archive')


def measure_targets(name, fixture, baseline_output, linked_output, *, missing_symbol=None, companion=None):
    args, targets = arguments(f'Measure {name} archive extraction in executed ACK images.')
    print(f'target     baseline   unused   {name:>6}   delta (bytes)')
    for target in targets:
        with tempfile.TemporaryDirectory(prefix='crisplib-ack-size-') as directory:
            measure(args, target, Path(directory), name, fixture, baseline_output, linked_output,
                    missing_symbol, companion)
