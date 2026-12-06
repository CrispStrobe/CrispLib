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
    root = root.resolve()
    path = (root / path).resolve()
    if not path.is_file() or not path.is_relative_to(root):
        raise ValueError(f'Expected a file in the SDK: {path}')
    return {'path': path.relative_to(root).as_posix(),
            'sha256': hashlib.sha256(path.read_bytes()).hexdigest()}


def qualification_inputs(root, inventory, consumer):
    record = file_record(root, inventory)
    manifest = json.loads((root / record['path']).read_text(), object_pairs_hook=unique_keys)
    paths = [*manifest['common'], *manifest['consumers'][consumer]]
    if not paths or len(paths) != len(set(paths)):
        raise ValueError(f'{inventory}: empty or duplicate qualification inputs for {consumer}')
    return [record, *(file_record(root, path) for path in sorted(paths))]


def success(module, consumer, source, fixture, replay):
    output = os.environ.get('CRISPLIB_EVIDENCE')
    if output:
        row = {'module': module, 'consumer': consumer,
               'source': file_record(ROOT, source), 'fixture': file_record(ROOT, fixture),
               'replay': file_record(ROOT, replay)}
        inventory = Path('abi/qualification') / (module + '.json')
        if (ROOT / inventory).is_file():
            row['inputs'] = qualification_inputs(ROOT, inventory, consumer)
        with open(output, 'a', encoding='utf-8') as destination:
            destination.write(json.dumps(row, sort_keys=True) + '\n')


if __name__ == '__main__':
    success(*sys.argv[1:])
