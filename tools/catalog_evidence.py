# SPDX-License-Identifier: MIT
"""Write a success record supplied by a completed replay, independently of the catalog."""
import hashlib
import json
import os
from pathlib import Path
import sys


ROOT = Path(__file__).resolve().parents[1]


def unique_keys(items):
    result = {}
    for key, value in items:
        if key in result:
            raise ValueError(f'Duplicate JSON key: {key}')
        result[key] = value
    return result


def file_record(root, path):
    path = (root / path).resolve()
    if not path.is_file() or not path.is_relative_to(root):
        raise ValueError(f'Expected a file in the SDK: {path}')
    return {'path': path.relative_to(root).as_posix(),
            'sha256': hashlib.sha256(path.read_bytes()).hexdigest()}


def success(module, consumer, source, fixture, replay):
    output = os.environ.get('CRISPLIB_EVIDENCE')
    if output:
        row = {'module': module, 'consumer': consumer,
               'source': file_record(ROOT, source), 'fixture': file_record(ROOT, fixture),
               'replay': file_record(ROOT, replay)}
        with open(output, 'a', encoding='utf-8') as destination:
            destination.write(json.dumps(row, sort_keys=True) + '\n')


if __name__ == '__main__':
    success(*sys.argv[1:])
