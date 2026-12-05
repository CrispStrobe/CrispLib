#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Compile and run the signed-i16 lower-bound fixtures for ACK language consumers."""
import argparse
import csv
import os
from pathlib import Path
import shutil
import subprocess
import tempfile

from catalog_evidence import ROOT, success


FIXTURES = ROOT / 'tests/search-ack'
BINDINGS = ROOT / 'bindings/ack'
CORE = ROOT / 'c/core/search.c'
SUFFIX = {'pascal-only': 'p', 'pascal': 'p', 'modula2': 'mod', 'ack-basic': 'bas'}
TARGETS = ['em44', 'em22', 'linux386', 'cpm', 'msdos86', 'em44-wasm', 'em22-wasm']


def literal(value, minimum):
    return minimum if value == -32768 else str(value)


def prepare_sources(work):
    with (ROOT / 'tests/vectors/search.tsv').open() as source:
        cases = list(csv.DictReader(source, delimiter='\t'))
    if not cases:
        raise ValueError('empty search vector set')
    statements, basic = [], []
    for row in cases:
        values = list(map(int, row['values'].split(','))) if row['values'] else []
        if len(values) > 16:
            raise ValueError(f"{row['name']}: fixture exceeds the ACK binding's 16-element block")
        key, pos, found = (int(row[field]) for field in ('key', 'position', 'found'))
        for i, value in enumerate(values):
            statements.append(f'items[{i}] := {literal(value, "minimum")};')
            basic.append(f'CLV%({i}) = {literal(value, "MN%")}')
        statements.append(f'Probe({len(values)}, {literal(key, "minimum")}, {pos}, {found}, 0);')
        basic.extend([f'CLN% = {len(values)}', f'CLK% = {literal(key, "MN%")}', 'GOSUB 8000',
                      'IF CLS% <> 0 THEN 900', f'IF CLP% <> {pos} THEN 900',
                      f'IF CLF% <> {found} THEN 900'])
    for ext, marker in [('p', '{ COMMON SEARCH VECTORS }'), ('mod', '(* COMMON SEARCH VECTORS *)')]:
        template = (FIXTURES / ('check.' + ext)).read_text()
        if template.count(marker) != 1:
            raise ValueError(f'missing vector insertion point in check.{ext}')
        (work / ('check.' + ext)).write_text(template.replace(marker, '\n'.join(statements)))
    basic.append('RETURN')
    block = '\n'.join(f'{10000 + n} {line}' for n, line in enumerate(basic))
    main = (FIXTURES / 'check.bas').read_text()
    routine = (BINDINGS / 'lower_bound.bas').read_text()
    for name, extra in [('check.bas', '6000 RETURN\n'), ('wide.bas', (FIXTURES / 'wide.bas').read_text())]:
        (work / name).write_text(main + extra + routine + block + '\n')
    return len(cases)


def run_target(target, args, work, count, env):
    machine = target.removesuffix('-wasm')
    ack = args.ack / 'bin/ack'
    options = [ack, '-m' + machine, '-I' + str(ROOT / 'include'),
               '-I' + str(BINDINGS), '-I' + str(ROOT / 'pascal/core')]
    runner = {
        'em44': [args.ack / 'lib/ack/em_int'], 'em22': [args.ack / 'lib/ack/em_int'],
        'cpm': [args.cpm_runner],
        'msdos86': ['node', ROOT / 'tests/cowgol/run-dos.mjs', args.brickwright_gui],
        'linux386': [args.qemu_i386] if args.qemu_i386 else [],
    }.get(target)
    if target.endswith('-wasm'):
        runner = ['node', ROOT / 'tests/ack/run-em.mjs', args.em_package]
    for route, ext in SUFFIX.items():
        directory = work / target / route
        directory.mkdir(parents=True)
        if ext == 'mod':
            shutil.copy(BINDINGS / 'CrispSearch.def', directory)
        program = directory / 'program'
        main = work / ('check.' + ext)
        if ext == 'bas' and machine in ('em44', 'linux386'):
            main = work / 'wide.bas'
        adapter = BINDINGS / ('search_basic.c' if ext == 'bas' else 'search_adapter.c')
        sources = ['-DCRISP_PASCAL_ONLY', main] if route == 'pascal-only' else [main, adapter, CORE]
        command = [*options, '-.' + ext, '-o', program, *sources]
        subprocess.run(command, cwd=directory, env=env, check=True, timeout=90)
        result = subprocess.run([*runner, program], cwd=directory, env=env, capture_output=True, timeout=60)
        expected = b'SEARCH OK\r\n' if target in ('cpm', 'msdos86') else b'SEARCH OK\n'
        if result.returncode or result.stdout != expected or result.stderr:
            raise RuntimeError(f'{target}/{route}: {result}')
        if machine == 'em22' and target == machine and route != 'pascal-only':
            missing = subprocess.run([*options, '-.' + ext, '-o', 'missing.out', main, adapter],
                                     cwd=directory, env=env, capture_output=True, timeout=90)
            symbol = b'cl_i16_search_step' if ext == 'bas' else b'cl_i16_lower_bound'
            if not missing.returncode or symbol not in missing.stdout + missing.stderr:
                raise RuntimeError(f'{route}: expected missing provider link failure for {symbol!r}')
        print(f'{target} {route}: {count} shared vectors + language controls; {program.stat().st_size} bytes')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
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
    with tempfile.TemporaryDirectory(prefix='crisplib-search-ack-') as directory:
        work = Path(directory)
        count = prepare_sources(work)
        for target in targets:
            run_target(target, args, work, count, os.environ | {'ACKDIR': str(args.ack)})
    for route in ('pascal', 'modula2', 'ack-basic'):
        success('crisp.search', route, CORE, FIXTURES / ('check.' + SUFFIX[route]), __file__)


if __name__ == '__main__':
    main()
