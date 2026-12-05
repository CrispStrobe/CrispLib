#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Emit the ACK v1 Pascal and Modula-2 declarations used by the linked fixtures."""
import argparse
import json
from pathlib import Path
import re

from catalog_evidence import ROOT

SCHEMA = ROOT / 'abi/bindings/ack-v1.json'
NOTICE = 'Generated from abi/bindings/ack-v1.json. SPDX-License-Identifier: MIT'
DIRECTIONS = {'index': {'in', 'out'}, 'octet': {'in', 'inout'}, 'i16': {'in'},
              'block': {'in', 'inout'}, 'flag': {'out'}, 'status': {'out'}}


def identifier(value):
    if not isinstance(value, str) or not re.fullmatch(r'[A-Za-z][A-Za-z0-9]*', value):
        raise ValueError(f'Invalid ACK identifier: {value!r}')
    return value


def render(schema):
    if schema['version'] != 1 or not schema['modules']:
        raise ValueError('Expected a nonempty ACK v1 procedure schema')
    files = {}
    symbols = set()
    for module, row in schema['modules'].items():
        identifier(module)
        definition = identifier(row['definition'])
        p_type, m_type, element = row['block']
        identifier(p_type)
        identifier(m_type)
        if element not in ('i16', 'octet'):
            raise ValueError(f'{module}: unsupported block element {element}')
        m_element = 'INTEGER' if element == 'i16' else 'CHAR'
        pascal = ['{ ' + NOTICE + ' }']
        modula = ['(*$F*)', '(* ' + NOTICE + ' *)', f'DEFINITION MODULE {definition};',
                  f'TYPE {m_type} = ARRAY [0..15] OF {m_element};']
        c = ['/* ' + NOTICE + ' */', '#include <crisp/types.h>']
        if not row['procedures']:
            raise ValueError(f'{module}: empty procedure list')
        for procedure, parameters in row['procedures'].items():
            identifier(procedure)
            if procedure.lower() in symbols:
                raise ValueError(f'Duplicate external symbol {procedure}')
            symbols.add(procedure.lower())
            p_args, m_args, c_args = [], [], []
            names = set()
            if not parameters or parameters[-1][1:] != ['status', 'out']:
                raise ValueError(f'{procedure}: missing final status output')
            for name, kind, direction in parameters:
                identifier(name)
                if name.lower() in names or direction not in DIRECTIONS.get(kind, ()):
                    raise ValueError(f'{procedure}: invalid parameter {name} {kind} {direction}')
                names.add(name.lower())
                by_ref = kind == 'block' or direction != 'in'
                p_args.append(('var ' if by_ref else '') + name + ': ' +
                              (p_type if kind == 'block' else 'integer'))
                m_args.append(('VAR ' if by_ref else '') + name + ': ' +
                              (m_type if kind == 'block' else 'INTEGER'))
                c_type = 'cl_u8' if kind == 'block' and element == 'octet' else 'int'
                const = 'const ' if kind == 'block' and direction == 'in' else ''
                c_args.append(const + c_type + (' *' if by_ref else ' ') + name)
            pascal.append(f'procedure {procedure}(' + ';\n    '.join(p_args) + '); extern;')
            modula.append(f'PROCEDURE {procedure}(' + ';\n    '.join(m_args) + ');')
            c.append(f'void {procedure}(' + ', '.join(c_args) + ');')
        modula.append(f'END {definition}.')
        for path, lines in [(module + '-external.p.inc', pascal), (definition + '.def', modula),
                            (module + '-abi.h', c)]:
            if path in files:
                raise ValueError(f'Duplicate output {path}')
            files[path] = '\n'.join(lines) + '\n'
    return files


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--check', action='store_true', help='verify checked-in output')
    args = parser.parse_args()
    files = render(json.loads(SCHEMA.read_text()))
    for filename, contents in files.items():
        path = ROOT / 'bindings/ack' / filename
        if args.check:
            if not path.is_file() or path.read_bytes() != contents.encode('utf-8'):
                raise SystemExit(f'Stale binding: {path.relative_to(ROOT)}')
        else:
            path.write_bytes(contents.encode('utf-8'))
    print(f'{len(files)} ACK declaration files {"verified" if args.check else "generated"}')


if __name__ == '__main__':
    main()
