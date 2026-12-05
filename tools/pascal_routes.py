#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Validate qualified Pascal supplier routes and list them in stable ID order."""
import hashlib
import json
import re
import sys

from catalog_evidence import ROOT, file_record, unique_keys

INDEX = 'abi/pascal-routes.json'
C89_ID = 'crisplib.crc16.c89'
C89_FILES = {
    'checksum.p': 'checksum.p',
    'provider/crc_adapter.c': 'bindings/ack/crc_adapter.c',
    'provider/crc16.c': 'c/core/crc16.c',
    'provider/include/crisp/crc16.h': 'include/crisp/crc16.h',
    'provider/include/crisp/types.h': 'include/crisp/types.h',
}


def version_one(record):
    return type(record.get('schemaVersion')) is int and record['schemaVersion'] == 1


def names(values):
    return (isinstance(values, list) and bool(values)
            and all(isinstance(value, str) and value.strip() for value in values)
            and len(set(values)) == len(values))


def validate_route(route, module):
    if (not version_one(route) or type(route.get('abiMajor')) is not int
            or (route.get('module'), route['abiMajor']) != (module['id'], module['abiMajor'])):
        raise ValueError('Unsupported Pascal package schema or module ABI')
    if (route.get('engine'), route.get('dialect'), route.get('target'), route.get('artifactFormat'),
            route.get('runner'), route.get('libraryProfile')) != (
            'ack', 'classical-pascal', 'em44', 'ack-linked-em', 'ack-em-int', 'p0'):
        raise ValueError('Unsupported Pascal engine, dialect or execution model')
    for field in ('wordBytes', 'pointerBytes'):
        if type(route.get(field)) is not int or route[field] != 4:
            raise ValueError(f'Unsupported Pascal EM44 {field}')
    if not names(route.get('operations')) or not names(route.get('requiredFeatures')):
        raise ValueError('Missing or duplicate Pascal operations or features')
    if not re.fullmatch(r'[0-9a-f]{64}', str(route.get('sourceSha256'))):
        raise ValueError('Invalid composed Pascal source digest')
    if route.get('provider') == 'standalone-pascal' and 'foreignAbi' in route and route['foreignAbi'] is None:
        if 'compilerRequest' in route or 'compilerFiles' in route:
            raise ValueError('Standalone Pascal route declares foreign compiler inputs')
        return
    if (route.get('provider'), route.get('foreignAbi')) != (C89_ID, 'ack-em44-pascal-c-v1'):
        raise ValueError('Unsupported Pascal provider or foreign ABI')
    expected_request = {
        'language': 'pascal', 'target': 'em44', 'optimize': 1, 'entrypoints': ['checksum.p'],
        'output': 'checksum.out', 'pascalProvider': {
            'schemaVersion': 1, 'id': C89_ID, 'model': 'em44',
            'sources': [name for name in C89_FILES if name.endswith('.c')]}
    }
    request = route.get('compilerRequest')
    # JSON comparison keeps integer and Boolean values distinct, including nested objects.
    if (json.dumps(request, sort_keys=True) != json.dumps(expected_request, sort_keys=True)
            or route.get('compilerFiles') != C89_FILES):
        raise ValueError('Invalid ACK Pascal compiler request or provider files')


def package_members(root, route_path, route_bytes, route):
    mixed = route['provider'] == C89_ID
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


def catalog(root):
    def read(path):
        return json.loads((root / path).read_bytes(), object_pairs_hook=unique_keys)

    index = read(INDEX)
    if not version_one(index) or not isinstance(index.get('routes'), list) or not index['routes']:
        raise ValueError('Unsupported or empty Pascal route index')
    modules = {}
    for path in sorted((root / 'abi/modules').glob('*.json')):
        module = read(path)
        if not module.get('id') or module['id'] in modules:
            raise ValueError(f'{path.name}: missing or duplicate module ID')
        modules[module['id']] = module

    routes = {}
    descriptors = set()
    identities = set()
    for row in index['routes']:
        route_id = row.get('id')
        if not isinstance(route_id, str) or not re.fullmatch('[a-z][a-z0-9.-]*', route_id) or route_id in routes:
            raise ValueError(f'Missing, invalid or duplicate Pascal route ID: {route_id!r}')
        for field in ('descriptor', 'report'):
            record = row[field]
            if file_record(root, record['path']) != record:
                raise ValueError(f'{route_id}: stale {field} or invalid path')
        path = row['descriptor']['path']
        route_bytes = (root / path).read_bytes()
        route = json.loads(route_bytes, object_pairs_hook=unique_keys)
        module = modules.get(route.get('module'))
        if module is None:
            raise ValueError(f'{route_id}: unknown module')
        validate_route(route, module)
        package_members(root, path, route_bytes, route)
        identity = (route['module'], route['abiMajor'], route['engine'], route['dialect'],
                    route['provider'], route['target'], route['runner'])
        if identity in identities:
            raise ValueError(f'{route_id}: duplicate Pascal route identity')
        identities.add(identity)
        descriptors.add(path)
        for field in ('compilerHost', 'compilerRevision', 'executionHosts', 'imageBytes', 'imageSha256'):
            if not row.get(field):
                raise ValueError(f'{route_id}: missing {field}')
        if (not names(row['executionHosts']) or not isinstance(row['compilerHost'], str)
                or not re.fullmatch('[a-f0-9]{40}', str(row['compilerRevision']))
                or type(row['imageBytes']) is not int or row['imageBytes'] <= 0
                or not re.fullmatch('[a-f0-9]{64}', str(row['imageSha256']))):
            raise ValueError(f'{route_id}: invalid compiler, runner or artifact identity')
        routes[route_id] = row
    expected = {p.relative_to(root).as_posix() for p in (root / 'abi/pascal').glob('*.json')}
    if descriptors != expected:
        raise ValueError(f'Pascal route index and descriptor directory disagree: {sorted(descriptors ^ expected)}')
    return dict(sorted(routes.items()))


def verify_image(row, data):
    if len(data) != row['imageBytes'] or hashlib.sha256(data).hexdigest() != row['imageSha256']:
        raise ValueError(f"{row['id']}: linked image differs from the qualified native build")


if __name__ == '__main__':
    try:
        print(json.dumps(list(catalog(ROOT).values()), indent=2))
    except (KeyError, TypeError, ValueError, OSError) as error:
        sys.exit(f'Invalid Pascal route catalog: {error}')
