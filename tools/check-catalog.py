#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Validate catalog metadata and compare required consumers with completed replays."""
import argparse
import json
import os
from pathlib import Path

from catalog_evidence import ROOT, file_record, qualification_inputs, unique_keys


CONSUMERS = {'c', 'pascal', 'modula2', 'ack-basic', 'cowgol', 'crispbasic',
             'crisplogo', 'brickwright-javascript', 'brickwright-python'}


def catalog(root):
    expected = {}
    files = sorted((root / 'abi/modules').glob('*.json'))
    if not files:
        raise ValueError('SDK catalog contains no integrated modules')
    for path in files:
        module = json.loads(path.read_text(), object_pairs_hook=unique_keys)
        name = module['id']
        if not isinstance(name, str) or not name or name in expected:
            raise ValueError(f'{path.name}: empty or duplicate module ID {name!r}')
        consumers = module['consumers']
        if set(consumers) != CONSUMERS:
            raise ValueError(f'{name}: missing {sorted(CONSUMERS - consumers.keys())}, '
                             f'unknown {sorted(consumers.keys() - CONSUMERS)}')
        source = file_record(root, module['source'])
        file_record(root, Path(module['includeDirectory']) / module['header'])
        expected[name] = {}
        for consumer, binding in consumers.items():
            expected[name][consumer] = {'module': name, 'consumer': consumer, 'source': source,
                                        'fixture': file_record(root, binding['fixture']),
                                        'replay': file_record(root, binding['replay'])}
            if 'qualificationInputs' in module:
                expected[name][consumer]['inputs'] = qualification_inputs(root, module['qualificationInputs'], consumer)
    return expected


def verify(expected, evidence, required):
    observed = set()
    for line_number, line in enumerate(evidence.read_text().splitlines(), start=1):
        row = json.loads(line, object_pairs_hook=unique_keys)
        name, consumer = row['module'], row['consumer']
        if expected.get(name, {}).get(consumer) != row:
            raise ValueError(f'{evidence}:{line_number}: unrecognized or stale replay for {name}/{consumer}')
        observed.add((name, consumer))
    missing = {(name, consumer) for name in expected for consumer in required} - observed
    if missing:
        raise ValueError('Missing successful replay: ' + ', '.join(f'{m}/{c}' for m, c in sorted(missing)))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    require = parser.add_mutually_exclusive_group()
    require.add_argument('--require', choices=sorted(CONSUMERS), nargs='+')
    require.add_argument('--require-all', action='store_true')
    parser.add_argument('--evidence', type=Path, default=os.environ.get('CRISPLIB_EVIDENCE'))
    args = parser.parse_args()
    expected = catalog(ROOT)
    required = CONSUMERS if args.require_all else set(args.require or [])
    if required:
        if not args.evidence:
            parser.error('set CRISPLIB_EVIDENCE or pass --evidence for execution checks')
        verify(expected, args.evidence, required)
        print(f'Executed {len(expected)} module(s) for {", ".join(sorted(required))}')
    else:
        print(f'Catalog metadata is valid for {len(expected)} module(s) and {len(CONSUMERS)} consumers')


if __name__ == '__main__':
    main()
