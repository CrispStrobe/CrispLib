#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Replay four fixed-array ACK callers against a module on the selected targets."""
import argparse
from dataclasses import dataclass
import os
from pathlib import Path
import shutil
import subprocess
import tempfile

from catalog_evidence import ROOT, success


BINDINGS = ROOT / 'bindings/ack'
SUFFIX = {'pascal-only': 'p', 'pascal': 'p', 'modula2': 'mod', 'ack-basic': 'bas'}
TARGETS = ['em44', 'em22', 'linux386', 'cpm', 'msdos86', 'em44-wasm', 'em22-wasm']


@dataclass(frozen=True)
class Module:
    name: str
    core: Path
    fixtures: Path
    definition: str
    adapter: str
    basic_adapter: str
    missing_symbol: bytes
    basic_missing_symbol: bytes
    output: bytes
    standalone_pascal: bool = True


def runner_for(args, target):
    runner = {
        'em44': [args.ack / 'lib/ack/em_int'], 'em22': [args.ack / 'lib/ack/em_int'],
        'cpm': [args.cpm_runner],
        'msdos86': ['node', ROOT / 'tests/cowgol/run-dos.mjs', args.brickwright_gui],
        'linux386': [args.qemu_i386] if args.qemu_i386 else [],
    }.get(target)
    if target.endswith('-wasm'):
        runner = ['node', ROOT / 'tests/ack/run-em.mjs', args.em_package]
    return runner


def run_target(module, target, args, work, count, env):
    machine = target.removesuffix('-wasm')
    ack = args.ack / 'bin/ack'
    options = [ack, '-m' + machine, '-I' + str(ROOT / 'include'),
               '-I' + str(BINDINGS), '-I' + str(ROOT / 'pascal/core')]
    runner = runner_for(args, target)
    for route, ext in SUFFIX.items():
        if route == 'pascal-only' and not module.standalone_pascal:
            continue
        directory = work / target / route
        directory.mkdir(parents=True)
        if ext == 'mod':
            shutil.copy(BINDINGS / module.definition, directory)
            shutil.copy(BINDINGS / 'CrispTypes.def', directory)
        program = directory / 'program'
        main = work / ('check.' + ext)
        if ext == 'bas' and machine in ('em44', 'linux386'):
            main = work / 'wide.bas'
        adapter = BINDINGS / (module.basic_adapter if ext == 'bas' else module.adapter)
        sources = ['-DCRISP_PASCAL_ONLY', main] if route == 'pascal-only' else [main, adapter, module.core]
        command = [*options, '-.' + ext, '-o', program, *sources]
        subprocess.run(command, cwd=directory, env=env, check=True, timeout=90)
        result = subprocess.run([*runner, program], cwd=directory, env=env, capture_output=True, timeout=60)
        expected = module.output + (b'\r\n' if target in ('cpm', 'msdos86') else b'\n')
        if result.returncode or result.stdout != expected or result.stderr:
            raise RuntimeError(f'{target}/{route}: {result}')
        if machine == 'em22' and target == machine and route != 'pascal-only':
            missing = subprocess.run([*options, '-.' + ext, '-o', 'missing.out', main, adapter],
                                     cwd=directory, env=env, capture_output=True, timeout=90)
            symbol = module.basic_missing_symbol if ext == 'bas' else module.missing_symbol
            if not missing.returncode or symbol not in missing.stdout + missing.stderr:
                raise RuntimeError(f'{route}: expected missing provider link failure for {symbol!r}')
        print(f'{target} {route}: {count} shared vectors + language controls; {program.stat().st_size} bytes')


def arguments(description):
    parser = argparse.ArgumentParser(description=description)
    parser.add_argument('--ack', type=Path, default=os.environ.get('ACKDIR'))
    parser.add_argument('--target', choices=TARGETS, action='append')
    parser.add_argument('--cpm-runner', type=Path, default=os.environ.get('ACK_CPM_EMU'))
    parser.add_argument('--qemu-i386', type=Path, default=shutil.which('qemu-i386'))
    parser.add_argument('--em-package', type=Path, default=os.environ.get('CRISP_EM_PACKAGE'))
    parser.add_argument('--brickwright-gui', type=Path, default=os.environ.get('CRISP_BRICK_GUI'))
    args = parser.parse_args()
    targets = args.target or ['em44', 'em22']
    if not args.ack or ('cpm' in targets and not args.cpm_runner) or (
        'msdos86' in targets and not args.brickwright_gui) or (
        any(t.endswith('-wasm') for t in targets) and not args.em_package):
        parser.error('supply the ACK SDK and the runner directories required by the selected targets')
    for field in ('ack', 'cpm_runner', 'qemu_i386', 'em_package', 'brickwright_gui'):
        if getattr(args, field):
            setattr(args, field, getattr(args, field).resolve())
    return args, targets


def replay(module, prepare_sources, entrypoint):
    args, targets = arguments(__doc__)
    with tempfile.TemporaryDirectory(prefix='crisplib-ack-array-') as directory:
        work = Path(directory)
        count = prepare_sources(work)
        for target in targets:
            run_target(module, target, args, work, count, os.environ | {'ACKDIR': str(args.ack)})
    for route in ('pascal', 'modula2', 'ack-basic'):
        success(module.name, route, module.core, module.fixtures / ('check.' + SUFFIX[route]), entrypoint)
