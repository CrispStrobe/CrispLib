#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Build twice, relocate, validate and compile the public standalone Pascal package."""
import argparse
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


def check_package(work):
    original = work / 'source'
    route = json.loads((ROOT / sdk.ROUTE).read_bytes())
    for member in [sdk.ROUTE, 'abi/modules/crc16.json', *route['inputs']]:
        dest = original / member
        dest.parent.mkdir(exist_ok=True, parents=True)
        shutil.copyfile(ROOT / member, dest)
    first = work / 'first.zip'
    relocated = work / 'relocated'
    relocated.mkdir()
    second = relocated / 'crc16-em44.zip'
    sdk.build(original, first)
    sdk.build(original, second)
    assert first.read_bytes() == second.read_bytes()
    sdk.verify(original, second)
    with ZipFile(first) as good, ZipFile(work / 'bad.zip', 'w') as bad:
        for item in good.namelist():
            data = good.read(item)
            bad.writestr(item, data + b'!' if item == 'checksum.map.json' else data)
    expect_error(lambda: sdk.verify(original, work / 'bad.zip'), 'checksum.map.json')
    for patch in [{'schemaVersion': 2}, {'foreignAbi': 'c89'}, {'provider': 'pascal-c'}]:
        (original / sdk.ROUTE).write_text(json.dumps({**route, **patch}))
        expect_error(lambda: sdk.build(original, second), 'Unsupported Pascal')
    (original / sdk.ROUTE).write_text(json.dumps(route))
    (original / 'pascal/core/crc16.p.inc').write_text('changed')
    expect_error(lambda: sdk.build(original, second), 'Stale Pascal package input')
    assert first.read_bytes() == second.read_bytes(), 'failed builds replaced the qualified package'
    shutil.rmtree(original)
    with ZipFile(second) as archive:
        archive.extractall(relocated)
    return relocated


def replay(work, ack, em):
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


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--ack', required=True, type=Path)
    parser.add_argument('--em-package', required=True, type=Path)
    args = parser.parse_args()
    with TemporaryDirectory(prefix='crisplib-pascal-sdk-') as temp:
        replay(check_package(Path(temp)), args.ack.resolve(), args.em_package.resolve())
    print('Standalone EM44 package: byte-identical rebuild, native/Wasm 10673/14736, refusals passed')
