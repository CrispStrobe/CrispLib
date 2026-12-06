#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Build twice, relocate, validate and compile the public Pascal packages."""
import argparse
import csv
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory
from zipfile import ZipFile

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / 'tools'))
from pascal_routes import catalog, verify_image

spec = importlib.util.spec_from_file_location('pascal_sdk', ROOT / 'tools/build-pascal-crc.py')
sdk = importlib.util.module_from_spec(spec)
spec.loader.exec_module(sdk)


def expect_error(action, diagnostic):
    try:
        action()
    except ValueError as error:
        assert diagnostic in str(error), str(error)
    else:
        raise AssertionError(f'Expected refusal: {diagnostic}')


def check_package(work, provider):
    route_path = sdk.ROUTES[provider]
    original = work / 'source'
    route = json.loads((ROOT / route_path).read_bytes())
    for member in [route_path, 'abi/modules/crc16.json', *route['inputs']]:
        dest = original / member
        dest.parent.mkdir(exist_ok=True, parents=True)
        shutil.copyfile(ROOT / member, dest)
    first = work / 'first.zip'
    relocated = work / 'relocated'
    relocated.mkdir()
    second = relocated / 'crc16-em44.zip'
    sdk.build(original, first, provider)
    sdk.build(original, second, provider)
    assert first.read_bytes() == second.read_bytes()
    sdk.verify(original, second, provider)
    with ZipFile(first) as good, ZipFile(work / 'bad.zip', 'w') as bad:
        for item in good.namelist():
            data = good.read(item)
            bad.writestr(item, data + b'!' if item == 'checksum.map.json' else data)
    expect_error(lambda: sdk.verify(original, work / 'bad.zip', provider), 'checksum.map.json')
    for patch in [{'schemaVersion': 2}, {'schemaVersion': True}, {'foreignAbi': 'c89'}, {'provider': 'pascal-c'}]:
        (original / route_path).write_text(json.dumps({**route, **patch}))
        expect_error(lambda: sdk.build(original, second, provider), 'Unsupported Pascal')
    if provider == 'c89':
        for request in [{'target': 'em22'}, {'pascalProvider': {**route['compilerRequest']['pascalProvider'], 'sources': []}}]:
            (original / route_path).write_text(json.dumps({**route, 'compilerRequest': {**route['compilerRequest'], **request}}))
            expect_error(lambda: sdk.build(original, second, provider), 'Invalid ACK Pascal compiler request')
    (original / route_path).write_text(json.dumps(route))
    dependency = 'c/core/crc16.c' if provider == 'c89' else 'pascal/core/crc16.p.inc'
    (original / dependency).write_text('changed')
    expect_error(lambda: sdk.build(original, second, provider), 'Stale Pascal package input')
    assert first.read_bytes() == second.read_bytes(), 'failed builds replaced the qualified package'
    shutil.rmtree(original)
    with ZipFile(second) as archive:
        archive.extractall(relocated)
    return relocated


def replay(work, ack, em, row):
    program = work / 'checksum.p'
    original = program.read_text()
    mapping = json.loads((work / 'checksum.map.json').read_bytes())
    command = [ack / 'bin/ack', '-mem44', '-.p', '-o', 'checksum.out', 'checksum.p']
    env = {**os.environ, 'ACKDIR': str(ack)}
    def compile_source():
        return subprocess.run(command, env=env, cwd=work, capture_output=True, timeout=90)

    for source, expected in [(original, b'10673\n'), (original.replace("'123456789'", "'123456788'"), b'14736\n')]:
        program.write_text(source)
        result = compile_source()
        assert result.returncode == 0, result.stderr
        if source == original:
            verify_image(row, (work / 'checksum.out').read_bytes())
        for runner in [[ack / 'lib/ack/em_int'], ['node', ROOT / 'tests/ack/run-em.mjs', em]]:
            run = subprocess.run([*runner, 'checksum.out'], env=env, cwd=work, capture_output=True, timeout=60)
            assert (run.returncode, run.stdout, run.stderr) == (0, expected, b''), run
    fragment = 'pascal/core/crc16.p.inc'
    lines = (work / fragment).read_text().splitlines()
    broken = 'feedback := (hi'
    expected_line = next(n for n, line in enumerate(lines, 1) if broken in line)
    program.write_text(original.replace(broken, 'feedback := (!!!hi'))
    result = compile_source()
    assert result.returncode != 0, 'damaged Pascal compiled'
    diagnostic = re.search(rb'"checksum.p", line (\d+): garbage char !', result.stderr + result.stdout)
    assert diagnostic, result.stderr
    line = int(diagnostic[1])
    span = next(span for span in mapping['spans'] if span['firstLine'] <= line <= span['lastLine'])
    assert (span['path'], span['sourceLine'] + line - span['firstLine']) == (fragment, expected_line)
    print(f'Compiler diagnostic checksum.p:{line} maps to {fragment}:{expected_line}')


def vector_program(work, editor):
    """Run each published vector through the byte and bounded-block entry points."""
    program = [editor[:editor.index('procedure printCrc')], """procedure checkVectors;
var hi, lo, blockHi, blockLo, status, count, errors: integer; bytes: clcrcdata;
  procedure flush;
  begin
    status := -1;
    clcrcblock(blockHi, blockLo, bytes, count, status);
    if status <> 0 then errors := errors + 1;
    count := 0
  end;
  procedure feed(octet: integer);
  begin
    status := -1;
    clcrcstep(hi, lo, octet, status);
    if status <> 0 then errors := errors + 1;
    count := count + 1;
    bytes[count] := chr(octet);
    if count = 16 then flush
  end;
begin"""]
    expected = []
    with (work / 'tests/vectors/crc16.tsv').open() as data:
        for row in csv.DictReader(data, delimiter='\t'):
            seed = int(row['seed_hex'], 16)
            octets = bytes.fromhex(row['input_hex'])
            program.extend([f'  hi := {seed >> 8}; lo := {seed & 255};',
                            '  blockHi := hi; blockLo := lo; errors := 0; count := 0;'])
            program.extend(f'  feed({octet});' for octet in octets)
            if not octets or len(octets) % 16:
                program.append('  flush;')
            program.append("  writeln(hi * 256 + lo:1, ' ', blockHi * 256 + blockLo:1, ' ', errors:1);")
            crc = int(row['expected_hex'], 16)
            expected.append(f'{crc} {crc} 0\n')
    return '\n'.join([*program, 'end;', 'begin checkVectors end.', '']), ''.join(expected)


def replay_c89(work, ack, em, wasm_compiler, row):
    route = json.loads((work / sdk.C89_ROUTE).read_bytes())
    program = work / 'checksum.p'
    original = program.read_text()
    provider = route['compilerRequest']['pascalProvider']
    sources = [route['compilerFiles'][name] for name in provider['sources']]
    flags = [ack / 'bin/ack', '-mem44', '-O1', '-.p', '-Iinclude']
    env = {**os.environ, 'ACKDIR': str(ack)}

    def command(args, success=True):
        result = subprocess.run(args, cwd=work, env=env, capture_output=True, timeout=90)
        assert (result.returncode == 0) == success, result
        return result

    cases = [('original', original, '10673\n'), ('edited', original.replace("'123456789'", "'123456788'"), '14736\n'),
             ('vectors', *vector_program(work, original))]
    # The upstream fixture exercises negative/over-capacity lengths, preserved state and guard words.
    guard = (work / 'tests/ack/check.p').read_text()
    cases.append(('guards', guard, 'CRC16 OK\n'))
    worker_cases = []
    for name, source, expected in cases:
        program.write_text(source)
        command([*flags, '-Ipascal/core', '-Ibindings/ack', 'checksum.p', *sources, '-o', 'checksum.out'])
        for runner in [[ack / 'lib/ack/em_int'], ['node', ROOT / 'tests/ack/run-em.mjs', em]]:
            result = command([*runner, 'checksum.out'])
            assert (result.stdout.decode(), result.stderr) == (expected, b''), result
        image = (work / 'checksum.out').read_bytes()
        if name == 'original':
            verify_image(row, image)
        digest = hashlib.sha256(image).hexdigest()
        print(f'{name}: {len(image)} EM44 bytes, sha256 {digest}, stdout {expected.strip()!r}')
        worker_cases.append(dict(name=name, source=source, expected=expected, imageSha256=digest))
    program.write_text(original)
    missing = command([*flags, 'checksum.p', sources[0], '-o', 'missing.out'], success=False)
    assert b'cl_crc16_byte' in missing.stderr + missing.stdout, missing
    command([ack / 'bin/ack', '-mem22', '-Iinclude', '-c.e', '-o', 'em22.e', sources[1]])
    mismatch = command([*flags, 'checksum.p', sources[0], 'em22.e', '-o', 'mismatch.out'], success=False)
    assert b'Inconsistent word size' in mismatch.stderr + mismatch.stdout, mismatch
    broken = 'procedure clcrcstep(var hi: integer;'
    assert broken in original
    program.write_text(original.replace(broken, broken.replace('integer', '!!!integer')))
    bad = command([*flags, 'checksum.p', *sources, '-o', 'bad.out'], success=False)
    diagnostic = re.search(rb'"checksum.p", line (\d+): garbage char !', bad.stderr + bad.stdout)
    assert diagnostic, bad
    line = int(diagnostic[1])
    mapping = json.loads((work / 'checksum.map.json').read_text())
    span = next(item for item in mapping['spans'] if item['firstLine'] <= line <= item['lastLine'])
    offset = span['sourceLine'] + line - span['firstLine']
    assert span['path'] == 'bindings/ack/crc16-external.p.inc'
    assert broken in (work / span['path']).read_text().splitlines()[offset - 1]
    print(f'Compiler diagnostic checksum.p:{line} maps to {span["path"]}:{offset}')
    program.write_text(original)
    command([*flags, 'checksum.p', *sources, '-o', 'recovered.out'])
    assert hashlib.sha256((work / 'recovered.out').read_bytes()).hexdigest() == worker_cases[0]['imageSha256']
    if wasm_compiler:
        subprocess.run(['node', ROOT / 'tests/pascal/test-em44-c89-worker.mjs', wasm_compiler, work],
                       input=json.dumps(worker_cases), text=True, check=True, timeout=240)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--ack', required=True, type=Path)
    parser.add_argument('--em-package', required=True, type=Path)
    parser.add_argument('--wasm-compiler', type=Path, help='also compare images from a provider-capable ACK Wasm package')
    args = parser.parse_args()
    rows = {row['descriptor']['path']: row for row in catalog(ROOT).values()}
    assert set(rows) == set(sdk.ROUTES.values()), 'Every indexed descriptor requires a replay'
    with TemporaryDirectory(prefix='crisplib-pascal-sdk-') as temp:
        for provider in sdk.ROUTES:
            base = Path(temp) / provider
            base.mkdir()
            work = check_package(base, provider)
            row = rows[sdk.ROUTES[provider]]
            if provider == 'c89':
                replay_c89(work, args.ack.resolve(), args.em_package.resolve(),
                           args.wasm_compiler.resolve() if args.wasm_compiler else None, row)
            else:
                replay(work, args.ack.resolve(), args.em_package.resolve(), row)
    print('Standalone and C89 EM44 packages passed rebuild, relocation, native/Wasm replay and refusals')
