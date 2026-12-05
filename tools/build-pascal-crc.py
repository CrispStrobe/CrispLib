#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Build the standalone EM44 CRC example and line map as a reproducible SDK ZIP."""
import argparse
import hashlib
import json
from pathlib import Path
import re
from tempfile import TemporaryDirectory
from zipfile import ZipFile, ZipInfo, ZIP_DEFLATED

from catalog_evidence import ROOT, file_record

ROUTE = 'abi/pascal/crc16-em44.json'


def members(root):
    route_bytes = (root / ROUTE).read_bytes()
    route = json.loads(route_bytes)
    module = json.loads((root / 'abi/modules/crc16.json').read_bytes())
    if route['schemaVersion'] != 1 or (route['module'], route['abiMajor']) != (module['id'], module['abiMajor']):
        raise ValueError('Unsupported Pascal package schema or module ABI')
    if (route['engine'], route['provider'], route['foreignAbi'], route['target'],
        route['wordBytes'], route['pointerBytes'], route['artifactFormat'], route['runner']) != (
        'ack', 'standalone-pascal', None, 'em44', 4, 4, 'ack-linked-em', 'ack-em-int'):
        raise ValueError('Unsupported Pascal engine, provider, foreign ABI or execution model')
    inputs = {}
    for path, sha in route['inputs'].items():
        if file_record(root, path) != {'path': path, 'sha256': sha}:
            raise ValueError(f'Stale Pascal package input: {path}')
        inputs[path] = (root / path).read_bytes()
    template = route['template']
    lines = []
    spans = []
    used = {template}
    for number, line in enumerate(inputs[template].decode().splitlines(keepends=True), 1):
        directive = re.fullmatch(r'#include "([^"]+)"\n', line)
        origin = template
        origin_line = number
        if directive:
            origin = directive[1]
            if origin not in inputs or origin == template:
                raise ValueError(f'Unregistered Pascal package include: {origin}')
            used.add(origin)
            origin_line = 1
            fragment = inputs[origin].decode().splitlines(keepends=True)
        else:
            fragment = [line]
        start = len(lines) + 1
        if spans and spans[-1]['path'] == origin and origin_line == (
                spans[-1]['sourceLine'] + start - spans[-1]['firstLine']):
            spans[-1]['lastLine'] += len(fragment)
        else:
            spans.append(dict(firstLine=start, lastLine=start+len(fragment)-1, path=origin, sourceLine=origin_line))
        lines.extend(fragment)
    if used != set(inputs):
        raise ValueError('Unused Pascal package input')
    source = ''.join(lines).encode()
    if hashlib.sha256(source).hexdigest() != route['sourceSha256']:
        raise ValueError('Composed checksum.p differs from route sourceSha256')
    mapping = dict(version=1, file='checksum.p', sourceSha256=route['sourceSha256'], spans=spans)
    return {**inputs, ROUTE: route_bytes, 'checksum.p': source,
            'checksum.map.json': (json.dumps(mapping, indent=2) + '\n').encode()}


def build(root, output):
    files = members(root)
    # Write a complete archive before replacing an existing output on retry.
    with TemporaryDirectory(dir=output.parent) as temp:
        staging = Path(temp) / 'package.zip'
        with ZipFile(staging, 'w') as archive:
            for name, data in sorted(files.items()):
                info = ZipInfo(name, date_time=(1980, 1, 1, 0, 0, 0))
                info.create_system = 3
                info.external_attr = 0o100644 << 16
                archive.writestr(info, data, compress_type=ZIP_DEFLATED, compresslevel=9)
        staging.replace(output)


def verify(root, package):
    expected = members(root)
    with ZipFile(package) as archive:
        if sorted(archive.namelist()) != sorted(expected):
            raise ValueError('Missing, duplicate or unexpected Pascal package member')
        for name, data in expected.items():
            if archive.read(name) != data:
                raise ValueError(f'Damaged Pascal package member: {name}')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('package', type=Path)
    parser.add_argument('--verify', action='store_true', help='check all members against the supplier sources')
    args = parser.parse_args()
    if args.verify:
        verify(ROOT, args.package)
    else:
        build(ROOT, args.package)
