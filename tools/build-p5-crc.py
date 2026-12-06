#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Compose the editable self-contained Pascal-P5 CRC-16 example from its supplier sources."""

import argparse
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
TEMPLATE = 'pascal/examples/crc16-p5.p.in'
INPUTS = ('pascal/core/crc16-type.p.inc', 'pascal/core/crc16.p.inc', 'LICENSE')


def compose(root, template=TEMPLATE):
    source = (root / template).read_bytes()
    for path in INPUTS:
        directive = f'#include "{path}"\n'.encode()
        if source.count(directive) != 1:
            raise ValueError(f'{template}: expected one include of {path}')
        source = source.replace(directive, (root / path).read_bytes())
    if any(line.startswith(b'#') for line in source.splitlines()):
        raise ValueError(f'{template}: unsupported include or preprocessor directive')
    return source


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('output', type=Path, help='editable Pascal source to write')
    args = parser.parse_args()
    args.output.write_bytes(compose(ROOT))
