#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Build a relocatable EM44 Pascal CRC example and line map as a reproducible SDK ZIP."""
import argparse
import hashlib
import json
from pathlib import Path
import re
from tempfile import TemporaryDirectory
from zipfile import ZipFile, ZipInfo, ZIP_DEFLATED

from catalog_evidence import ROOT, unique_keys

ROUTE = 'abi/pascal/crc16-em44.json'


C89_ROUTE = 'abi/pascal/crc16-em44-c89.json'
ROUTES = {'standalone-pascal': ROUTE, 'c89': C89_ROUTE}
C89_ID = 'crisplib.crc16.c89'
C89_FILES = {
    'checksum.p': 'checksum.p',
    'provider/crc_adapter.c': 'bindings/ack/crc_adapter.c',
    'provider/crc16.c': 'c/core/crc16.c',
    'provider/include/crisp/crc16.h': 'include/crisp/crc16.h',
    'provider/include/crisp/types.h': 'include/crisp/types.h',
}


def members(root, provider='standalone-pascal'):
    route_path = ROUTES[provider]
    route_bytes = (root / route_path).read_bytes()
    route = json.loads(route_bytes, object_pairs_hook=unique_keys)
    module = json.loads((root / 'abi/modules/crc16.json').read_bytes())
    if type(route['schemaVersion']) is not int or route['schemaVersion'] != 1 or (
            route['module'], route['abiMajor']) != (module['id'], module['abiMajor']):
        raise ValueError('Unsupported Pascal package schema or module ABI')
    mixed = provider == 'c89'
    identity = (C89_ID, 'ack-em44-pascal-c-v1') if mixed else ('standalone-pascal', None)
    if (route['engine'], route['provider'], route['foreignAbi'], route['target'],
        route['wordBytes'], route['pointerBytes'], route['artifactFormat'], route['runner']) != (
        'ack', *identity, 'em44', 4, 4, 'ack-linked-em', 'ack-em-int'):
        raise ValueError('Unsupported Pascal engine, provider, foreign ABI or execution model')
    if mixed:
        expected_request = {
            'language': 'pascal', 'target': 'em44', 'optimize': 1, 'entrypoints': ['checksum.p'],
            'output': 'checksum.out', 'pascalProvider': {
                'schemaVersion': 1, 'id': C89_ID, 'model': 'em44',
                'sources': [name for name in C89_FILES if name.endswith('.c')]}
        }
        if route['compilerRequest'] != expected_request or route['compilerFiles'] != C89_FILES:
            raise ValueError('Invalid ACK Pascal compiler request or provider files')
    inputs = {}
    for path, sha in route['inputs'].items():
        member = (root / path).resolve()
        if not member.is_relative_to(root) or member.relative_to(root).as_posix() != path:
            raise ValueError(f'Invalid Pascal package input path: {path}')
        data = member.read_bytes()
        if hashlib.sha256(data).hexdigest() != sha:
            raise ValueError(f'Stale Pascal package input: {path}')
        inputs[path] = data
    template = route['template']
    lines = []
    spans = []
    used = {template}
    if mixed:
        used.update(set(C89_FILES.values()) - {'checksum.p'})
        used.update(('tests/ack/check.p', 'tests/vectors/crc16.tsv'))
    for number, line in enumerate(inputs[template].decode().splitlines(keepends=True), 1):
        directive = re.fullmatch(r'#include "([^"]+)"\n', line)
        origin = template
        origin_line = number
        if directive:
            origin = directive[1]
            if mixed and origin == 'pascal/core/crc16.p.inc':
                origin = 'bindings/ack/crc16-external.p.inc'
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
        raise ValueError('Missing or unused Pascal package input')
    source = ''.join(lines).encode()
    if hashlib.sha256(source).hexdigest() != route['sourceSha256']:
        raise ValueError('Composed checksum.p differs from route sourceSha256')
    mapping = dict(version=1, file='checksum.p', sourceSha256=route['sourceSha256'], spans=spans)
    return {**inputs, route_path: route_bytes, 'checksum.p': source,
            'checksum.map.json': (json.dumps(mapping, indent=2) + '\n').encode()}


def build(root, output, provider='standalone-pascal'):
    files = members(root, provider)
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


def verify(root, package, provider='standalone-pascal'):
    expected = members(root, provider)
    with ZipFile(package) as archive:
        if sorted(archive.namelist()) != sorted(expected):
            raise ValueError('Missing, duplicate or unexpected Pascal package member')
        for name, data in expected.items():
            if archive.read(name) != data:
                raise ValueError(f'Damaged Pascal package member: {name}')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('package', type=Path)
    parser.add_argument('--provider', choices=ROUTES, default='standalone-pascal')
    parser.add_argument('--verify', action='store_true', help='check all members against the supplier sources')
    args = parser.parse_args()
    if args.verify:
        verify(ROOT, args.package, args.provider)
    else:
        build(ROOT, args.package, args.provider)
