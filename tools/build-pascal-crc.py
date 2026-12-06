#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Build a relocatable EM44 Pascal CRC example and line map as a reproducible SDK ZIP."""
import argparse
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZipFile, ZipInfo, ZIP_DEFLATED

from catalog_evidence import ROOT, unique_keys
from pascal_routes import C89_ID, package_members, validate_route

ROUTE = 'abi/pascal/crc16-em44.json'


C89_ROUTE = 'abi/pascal/crc16-em44-c89.json'
ROUTES = {'standalone-pascal': ROUTE, 'c89': C89_ROUTE}


def members(root, provider='standalone-pascal'):
    route_path = ROUTES[provider]
    route_bytes = (root / route_path).read_bytes()
    route = json.loads(route_bytes, object_pairs_hook=unique_keys)
    module = json.loads((root / 'abi/modules/crc16.json').read_bytes())
    validate_route(route, module)
    mixed = provider == 'c89'
    if route['provider'] != (C89_ID if mixed else 'standalone-pascal'):
        raise ValueError('Unsupported Pascal provider for this package')
    return package_members(root, route_path, route_bytes, route)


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
