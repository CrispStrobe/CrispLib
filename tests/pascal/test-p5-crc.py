#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Replay the fixed-bound caller and CRC vectors with Brickwright's pinned native P5 evaluator."""

import argparse
import hashlib
import importlib.util
import json
from pathlib import Path
import re
from tempfile import TemporaryDirectory

from crc_vectors import vector_program

ROOT = Path(__file__).resolve().parents[2]


def load(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def digest(data):
    return hashlib.sha256(data).hexdigest()


def replay(args):
    source_tool = load('p5_crc', ROOT / 'tools/build-p5-crc.py')
    native = load('p5_native', args.p5_tools / 'verify-native.py')
    images = args.images.resolve()
    em_int = args.ackdir.resolve() / 'lib/ack/em_int'
    receipt = json.loads((images / 'build.json').read_bytes())
    pin = load('p5_build', args.p5_tools / 'build.py')
    for name, expected in pin.IMAGE_HASHES.items():
        if digest((images / name).read_bytes()) != expected or receipt['images'][name]['sha256'] != expected:
            raise ValueError(f'Unqualified P5 image: {name}')
    original = source_tool.compose(ROOT)
    edit = b"'123456789'"
    if original.count(edit) != 1:
        raise ValueError('Expected exactly one editable checksum input')
    vectors, expected = vector_program(ROOT, original.decode())
    results = {}
    browser_cases = []
    for name, source, output in [
        ('original', original, b'10673\n'),
        ('edited', original.replace(edit, b"'123456788'"), b'14736\n'),
        ('vectors', vectors.encode(), expected.encode()),
    ]:
        code = native.compile_source(em_int, images, 'checksum.pas', source)
        native.check_output(native.interpret(em_int, images, code), output)
        results[name] = dict(sourceSha256=digest(source), pcodeSha256=digest(code),
                             pcodeBytes=len(code), stdout=output.decode())
        if name in ('original', 'edited'):
            browser_cases.append(dict(name='crc16-' + name, source=source.decode(),
                                      stdout=output.decode(), pcodeBytes=len(code), pcodeSha256=digest(code)))
    if results['original']['pcodeSha256'] == results['edited']['pcodeSha256']:
        raise ValueError('The two caller edits produced the same P-code')

    # The ACK caller uses a level-1 conformant formal array parameter.
    template = 'pascal/examples/crc16-em44.p.in'
    old = source_tool.compose(ROOT, template)
    line = next(i for i, row in enumerate(old.splitlines(), 1) if row.startswith(b'procedure printCrc'))
    with TemporaryDirectory() as directory:
        work = Path(directory)
        (work / 'ack.pas').write_bytes(old)
        result = native.invoke(em_int, images / 'pcom.em', work, ['ack.pas', 'code.p5'])
        if (result.returncode or not re.search(rb'^Errors in program: [1-9]\d*$', result.stdout, re.M)
                or not re.search(rb'^\s*' + str(line).encode() + rb' +\*\*\*\* +\^', result.stdout, re.M)):
            raise ValueError(f'Expected P5 to refuse the ACK conformant parameter at line {line}')
        results['unsupportedCaller'] = {'sourceSha256': digest(old), 'line': line}
    if args.browser_cases:
        args.browser_cases.write_text(json.dumps(browser_cases, indent=2) + '\n', encoding='utf-8')
    return dict(p5Revision=receipt['p5Revision'], ackRevision=receipt['ackRevision'],
                engineImages=receipt['images'], inputs={p: digest((ROOT / p).read_bytes()) for p in
                (source_tool.TEMPLATE, *source_tool.INPUTS, 'tests/vectors/crc16.tsv')}, cases=results)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--ackdir', type=Path, required=True)
    parser.add_argument('--images', type=Path, required=True, help='directory produced by P5 build.py')
    parser.add_argument('--p5-tools', type=Path, required=True, help='Brickwright services/pascal-variants/p5')
    parser.add_argument('--browser-cases', type=Path, help='write the two edits for the offline Chromium replay')
    print(json.dumps(replay(parser.parse_args()), indent=2))
