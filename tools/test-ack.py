#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Run the C, Pascal, Modula-2 and ACK BASIC CRC fixtures using a real ACK SDK."""
import argparse
import os
from pathlib import Path
from catalog_evidence import success
import shutil
import subprocess
import tempfile


ROOT = Path(__file__).resolve().parents[1]
FIXTURES = ROOT / 'tests/ack'
CORE = ROOT / 'c/core/crc16.c'
BINDINGS = ROOT / 'bindings/ack'
ADAPTER = BINDINGS / 'crc_adapter.c'
ROUTES = {
    'c': ('c', [CORE]),
    'pascal-only': ('p', []),
    'pascal-c': ('p', [ADAPTER, CORE]),
    'modula2-c': ('mod', [ADAPTER, CORE]),
    'ackbasic-c': ('bas', [ADAPTER, CORE]),
}


def check_refusal(command, work, env, diagnostic):
    result = subprocess.run(command, cwd=work, env=env, capture_output=True,
                            timeout=90)
    if result.returncode == 0 or diagnostic not in result.stdout + result.stderr:
        raise RuntimeError(f'expected failed link mentioning {diagnostic!r}: {result}')


def verify_target(args, work, target, env):
    ack = args.ack / 'bin/ack'
    flags = [ack, '-m' + target.removesuffix('-wasm'), '-I' + str(ROOT / 'include'),
             '-I' + str(ROOT / 'pascal/core'), '-I' + str(BINDINGS)]
    for route, (suffix, sources) in ROUTES.items():
        directory = work / target / route
        directory.mkdir(parents=True)
        # The Modula-2 frontend looks for definition modules in its working directory.
        if suffix == 'mod':
            shutil.copy(BINDINGS / 'CrispCRC.def', directory)
            shutil.copy(BINDINGS / 'CrispTypes.def', directory)
        extra = ['-DCRISP_PASCAL_ONLY'] if route == 'pascal-only' else []
        source = FIXTURES / ('check.' + suffix)
        image = directory / 'program'
        command = [*flags, '-.' + suffix, *extra, '-o', image, source, *sources]
        subprocess.run(command, cwd=directory, env=env, check=True, timeout=90)
        runner = []
        if target.endswith('-wasm'):
            runner = ['node', FIXTURES / 'run-em.mjs', args.em_package]
        elif target == 'msdos86':
            runner = ['node', ROOT / 'tests/cowgol/run-dos.mjs', args.brickwright_gui]
        elif target in ('em44', 'em22'):
            runner = [args.ack / 'lib/ack/em_int']
        elif target == 'linux386' and args.qemu_i386:
            runner = [args.qemu_i386]
        elif target == 'cpm':
            runner = [args.cpm_runner]
        result = subprocess.run([*runner, image], cwd=directory, env=env,
                                capture_output=True, timeout=60)
        expected = b'CRC16 OK\r\n' if target in ('cpm', 'msdos86') else b'CRC16 OK\n'
        if result.returncode or result.stdout != expected or result.stderr:
            raise RuntimeError(f'{target}/{route}: {result}')
        print(f'{target:8} {route:12} {image.stat().st_size:6} bytes  CRC16 OK')

    if target == 'em22':
        directory = work / target / 'pascal-c'
        base = [*flags, '-.p', '-o', 'mismatch', FIXTURES / 'check.p', ADAPTER]
        check_refusal(base, directory, env, b'cl_crc16_byte')
        wrong = directory / 'wrong-model.e'
        subprocess.run([ack, '-mem44', '-c.e', '-I' + str(ROOT / 'include'),
                        '-o', wrong, CORE], cwd=directory, env=env, check=True, timeout=90)
        check_refusal([*base, wrong], directory, env, b'Inconsistent word size')
        print('em22     refused missing CRC provider and EM44 provider')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--ack', type=Path, required=True,
                        help='installed ACK SDK root containing bin/ack and lib/ack/em_int')
    parser.add_argument('--target', choices=['em44', 'em22', 'linux386', 'cpm', 'msdos86',
                                             'em44-wasm', 'em22-wasm'],
                        action='append', help='repeatable, defaults to em44 and em22')
    parser.add_argument('--qemu-i386', type=Path,
                        help='optional Linux user-mode emulator for linux386')
    parser.add_argument('--cpm-runner', type=Path,
                        help='ACK plat/cpm/emu executable for the cpm target')
    parser.add_argument('--brickwright-gui', type=Path,
                        help='Brickwright overlay/scratch-gui containing its DOS86 bench')
    parser.add_argument('--em-package', type=Path,
                        help='Brickwright static/ack-wasm-cpm containing em.mjs')
    args = parser.parse_args()
    if args.target and 'msdos86' in args.target and not args.brickwright_gui:
        parser.error('--target msdos86 requires --brickwright-gui')
    if any(t.endswith('-wasm') for t in args.target or []) and not args.em_package:
        parser.error('Wasm EM targets require --em-package')
    if args.target and 'cpm' in args.target and not args.cpm_runner:
        parser.error('--target cpm requires --cpm-runner')
    args.ack = args.ack.resolve()
    for key in ('qemu_i386', 'cpm_runner', 'brickwright_gui', 'em_package'):
        if getattr(args, key):
            setattr(args, key, getattr(args, key).resolve())
    env = {**os.environ, 'ACKDIR': str(args.ack)}
    with tempfile.TemporaryDirectory(prefix='crisplib-ack-') as temporary:
        for target in args.target or ['em44', 'em22']:
            verify_target(args, Path(temporary), target, env)
    for consumer, suffix in [('pascal', 'p'), ('modula2', 'mod'), ('ack-basic', 'bas')]:
        success('crisp.crc16', consumer, CORE, FIXTURES / ('check.' + suffix), __file__)


if __name__ == '__main__':
    main()
