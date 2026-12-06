#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Replay FNclbcddecode through CrispBASIC's compiler and interpreter entry points."""
import argparse
import os
from pathlib import Path
import runpy
import shutil
import tempfile

from catalog_evidence import success
import csv

tools = Path(__file__).resolve().parent
shared = runpy.run_path(str(tools / "test-basic-logo.py"))
SDK, INCLUDES, run, check = (shared[k] for k in ("SDK", "INCLUDES", "run", "check"))
core = SDK / "c/core/bcd_decode.c"
fixture = SDK / "tests/bcd_decode-basic/check.bas"
arguments = ['32768', '65536', '4294967296', '-4294967296', '3.5', '32767.5']
error_source = '10 ON ERROR PRINT ;ERR:END\n20 PRINT ;FNclbcddecode("bad")\n'


def programs():
    yield 'example', fixture.read_text(), [0, 9, 42, 99, -1, -1]
    yield 'combined', fixture.with_name('combined.bas').read_text(), [1439]
    with (SDK / 'tests/vectors/bcd_decode.tsv').open() as vectors:
        rows = list(csv.DictReader(vectors, delimiter='\t'))
    for start in range(0, len(rows), 10):
        batch = rows[start:start + 10]
        source = ''.join(f"{10*i} PRINT ;FNclbcddecode({row['value']})\n" for i, row in enumerate(batch, 1))
        yield f'vectors-{start}', source + '900 END\n', [int(row['expected']) for row in batch]
    # Encode every decimal value independently, then check all 256 byte patterns.
    valid = {16*(n//10) + n%10: n for n in range(100)}
    yield 'all bytes', '10 FOR I%=0 TO 255\n20 PRINT ;FNclbcddecode(I%)\n30 NEXT\n40 END\n', [
        valid.get(byte, -1) for byte in range(256)]
    source = ''.join(f'{10*i} PRINT ;FNclbcddecode({v})\n' for i, v in enumerate(arguments, 1))
    yield 'rich', source + '900 END\n', [-1] * len(arguments)


def replay(args, work):
    app, generated, image = (work / name for name in ('main.bas', 'main.c', 'program'))
    cli = ['node', args.basic / 'bin/crispbasic.mjs', 'compile', app, '--emit-c',
           '--allow-crisplib-bcd-decode', '-o', generated]
    ack = args.ack_sdk
    models = [(m, m, ack / 'lib/ack/em_int') for m in ('em22', 'em44')] if ack else []
    if args.i386_runner:
        models.append(('linux386', 'native', args.i386_runner))
    if args.cpm_runner:
        cpm_model = runpy.run_path(str(tools / 'test-search-basic-logo.py'))['cpm_model']
        models.append((cpm_model(ack, args.ack_boot, work), 'cpm8080', args.cpm_runner))

    if args.basic_native:
        shim = work / 'basic.so'
        dispatch = ['-DCL_BBCSDL_CLANG_DISPATCH'] if args.clang_dispatch else []
        run([args.cc, '-std=c99', '-fPIC', '-shared', *dispatch, *INCLUDES,
             SDK / 'bindings/basic/bcd_decode-interpreter.c', core, '-o', shim], work)
        native_env = dict(os.environ, LD_PRELOAD=str(shim))
        definition = (SDK / 'bindings/basic/bcd_decode-interpreter.bas').read_text()

    for name, source, expected in programs():
        if args.basic_native:
            app.write_text(source + definition)
            check(name + ' BBCSDL', [args.basic_native, app], expected, work, env=native_env)
        app.write_text(source)
        for dialect in (['c99'] if name == 'rich' else ['c99', 'c89']):
            profile = ['--numeric-profile', 'portable-integer'] if dialect == 'c89' else []
            run([*cli, *profile], work)
            link = [args.cc, '-std=' + dialect, '-pedantic-errors', *INCLUDES, generated]
            if name == 'example':
                run([*link, '-lm', '-o', image], work, reject='crisp_bcd_decode')
            run([*link, core, '-lm', '-o', image], work)
            check(name + ' ' + dialect, [image], expected, work)
        if args.emcc:
            run([*cli, '--target', 'wasm32-wasi'], work)
            wasm = work / 'main.wasm'
            run([args.emcc, '-O2', '-sSTANDALONE_WASM=1', '-sSUPPORT_LONGJMP=wasm',
                 *INCLUDES, generated, core, '-lm', '-o', wasm], work)
            check(name + ' WASI', ['node', '--no-warnings', SDK / 'tests/basic/run-wasi.mjs', wasm], expected, work)
        for model, target, runner in models if name != 'rich' else ():
            run([*cli, '--target', target, '--numeric-profile', 'portable-integer'], work)
            run([ack / 'bin/ack', '-m' + model, '-.c', *INCLUDES, '-o', image, generated, core],
                work, env=dict(os.environ, ACKDIR=str(ack)))
            check(name + ' ' + model, [runner, image], expected, work)

    if args.basic_native:
        app.write_text(error_source + definition)
        check('BBCSDL type error', [args.basic_native, app], [6], work, env=native_env)
    app.write_text('10 PRINT ;FNclbcddecode("bad")\n20 END\n')
    run(cli, work)
    run([args.cc, '-std=c99', *INCLUDES, generated, core, '-lm', '-o', image], work)
    run([image], work, reject='type mismatch')


def browser(args, work):
    public = work / 'public'
    shutil.copytree(args.basic / 'src', public / 'basic/src')
    release = work / 'release'
    run(['node', args.basic / 'scripts/stage-release.mjs', '--from', args.basic_wasm, '--out', release], work)
    if (release / 'CRISPLIB-LICENSE.txt').read_bytes() != (SDK / 'LICENSE').read_bytes():
        raise RuntimeError('staged license differs from CrispLib')
    runtime = public / 'basic/.build/wasm'
    runtime.mkdir(parents=True)
    for name in ('crispbasic.mjs', 'crispbasic.wasm'):
        shutil.copyfile(release / name, runtime / name)
    cases = [('basic', source, expected, False) for _, source, expected in programs()]
    cases.append(('basic', error_source, [6], False))
    runpy.run_path(str(tools / 'test-basic-logo-browser.py'))['run_workers'](public, cases, args.chromium)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    path = lambda p: Path(p).resolve()
    parser.add_argument('--basic', type=path, required=True)
    for option in ('basic-native', 'basic-wasm', 'chromium', 'emcc', 'ack-sdk', 'ack-boot', 'i386-runner', 'cpm-runner'):
        parser.add_argument('--' + option, type=path)
    parser.add_argument('--cc', default=os.environ.get('CC', 'cc'))
    parser.add_argument('--clang-dispatch', action='store_true')
    args = parser.parse_args()
    if args.i386_runner and not args.ack_sdk:
        parser.error('--i386-runner needs --ack-sdk')
    if args.cpm_runner and not (args.ack_sdk and args.ack_boot):
        parser.error('--cpm-runner needs --ack-sdk and --ack-boot')
    with tempfile.TemporaryDirectory(prefix='bcd_decode-basic-') as tmp:
        replay(args, Path(tmp))
        if args.basic_wasm:
            browser(args, Path(tmp))
        success('crisp.bcd_decode', 'crispbasic', core, fixture, __file__)


if __name__ == '__main__':
    main()
