#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Emit the ACK v1 Pascal and Modula-2 declarations used by the linked fixtures."""
import argparse
import json
import re

from catalog_evidence import ROOT, unique_keys

SCHEMA = ROOT / 'abi/bindings/ack-v1.json'
NOTICE = 'Generated from abi/bindings/ack-v1.json. SPDX-License-Identifier: MIT'
DIRECTIONS = {'index': {'in', 'out'}, 'octet': {'in', 'inout'}, 'i16': {'in'},
              'block': {'in', 'inout'}, 'flag': {'out'}, 'status': {'out'}}

# A schema name must be usable in all three output languages.
KEYWORDS = frozenset("""
    and array asm auto begin break by case char const continue definition
    div do double downto else elsif end enum exit export extern file float
    for forward from function goto if implementation import in int integer
    label long loop mod module not of or packed pointer procedure program
    qualified record register repeat return set short signed sizeof static
    struct switch then to type typedef union unsigned until var void volatile
    while with
""".split())


def identifier(value):
    if (not isinstance(value, str) or not re.fullmatch(r'[A-Za-z][A-Za-z0-9]*', value)
            or value.lower() in KEYWORDS):
        raise ValueError(f'Invalid ACK identifier: {value!r}')
    return value


def render(schema):
    if (set(schema) != {'version', 'modules'} or type(schema['version']) is not int
            or schema['version'] != 1 or not schema['modules']):
        raise ValueError('Expected a nonempty ACK v1 procedure schema')
    files = {}
    symbols = set()
    type_names = set()
    layouts = {}
    type_section = []
    includes = []
    notice = '{ ' + NOTICE + ' }'
    m_types = {'i16': ('I16Block', 'INTEGER'), 'octet': ('ByteBlock', 'CHAR')}
    used_blocks = set()

    def add(path, lines):
        if path.lower() in {name.lower() for name in files}:
            raise ValueError(f'Duplicate output {path}')
        files[path] = '\n'.join(lines) + '\n'

    for module, row in sorted(schema['modules'].items()):
        identifier(module)
        # The micro PRNG takes and returns one native ACK integer. No array
        # type or out-parameter is needed to represent this ABI.
        if set(row) == {'definition', 'functions'}:
            definition = identifier(row['definition'])
            pascal = [notice]
            modula = ['(*$F*)', '(* ' + NOTICE + ' *)', f'DEFINITION MODULE {definition};']
            c = ['/* ' + NOTICE + ' */']
            if not row['functions']:
                raise ValueError(f'{module}: empty function list')
            for name, signature in row['functions'].items():
                identifier(name)
                if name.lower() in type_names or name.lower() in symbols:
                    raise ValueError(f'Duplicate external symbol {name}')
                symbols.add(name.lower())
                if (set(signature) not in ({'parameter', 'type', 'returns'}, {'parameters', 'type', 'returns'}) or
                        (signature['type'], signature['returns']) != ('integer', 'integer')):
                    raise ValueError(f'{name}: unsupported scalar function signature')
                params = signature.get('parameters', [signature.get('parameter')])
                if not isinstance(params, list) or not params:
                    raise ValueError(f'{name}: expected scalar parameters')
                params = [identifier(param) for param in params]
                if len({param.lower() for param in params}) != len(params):
                    raise ValueError(f'{name}: duplicate scalar parameter')
                p_args = ', '.join(params)
                c_args = ', '.join('int ' + param for param in params)
                pascal.append(f'function {name}({p_args}: integer): integer; extern;')
                modula.append(f'PROCEDURE {name}({p_args}: INTEGER): INTEGER;')
                c.append(f'int {name}({c_args});')
            modula.append(f'END {definition}.')
            add(f'bindings/ack/{module}-external.p.inc', pascal)
            add(f'bindings/ack/{definition}.def', modula)
            add(f'bindings/ack/{module}-abi.h', c)
            includes.append(f'#include "{module}-external.p.inc"')
            continue
        if set(row) - {'blockLength'} != {'definition', 'block', 'procedures'}:
            raise ValueError(f'{module}: unsupported ACK v1 binding fields')
        definition = identifier(row['definition'])
        p_type, m_type, element = row['block']
        length = row.get('blockLength', 16)
        if type(length) is not int or not 1 <= length <= 32767:
            raise ValueError(f'{module}: invalid block length {length!r}')
        identifier(p_type)
        identifier(m_type)
        if element not in ('i16', 'octet'):
            raise ValueError(f'{module}: unsupported block element {element}')
        if p_type.lower() in type_names or p_type.lower() in symbols:
            raise ValueError(f'Duplicate Pascal declaration {p_type}')
        type_names.add(p_type.lower())
        # CRC uses Pascal's 1-based packed char block. Signed integer blocks
        # start at 0 and must share one named type for VAR parameter identity.
        layout = (f'array[0..{length - 1}] of integer' if element == 'i16'
                  else f'packed array[1..{length}] of char')
        add(f'pascal/core/{module}-type.p.inc', [notice, f'type {p_type} = {layout};'])
        declaration = f'{p_type} = {layouts.get(layout, layout)};'
        type_section.append(('type ' if not type_section else '     ') + declaration)
        layouts.setdefault(layout, p_type)
        includes.append(f'#include "{module}-external.p.inc"')
        canonical, m_element = m_types[element]
        if length != 16:
            canonical += str(length)
        used_blocks.add((element, length, canonical, m_element))
        pascal = ['{ ' + NOTICE + ' }']
        modula = ['(*$F*)', '(* ' + NOTICE + ' *)', f'DEFINITION MODULE {definition};',
                  'IMPORT CrispTypes;', f'TYPE {m_type} = CrispTypes.{canonical};']
        c = ['/* ' + NOTICE + ' */', '#include <crisp/types.h>']
        if not row['procedures']:
            raise ValueError(f'{module}: empty procedure list')
        for procedure, parameters in row['procedures'].items():
            identifier(procedure)
            if procedure.lower() in type_names or procedure.lower() in symbols:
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
        add(f'bindings/ack/{module}-external.p.inc', pascal)
        add(f'bindings/ack/{definition}.def', modula)
        add(f'bindings/ack/{module}-abi.h', c)
    definitions = [f'    {name} = ARRAY [0..{length - 1}] OF {element};'
                   for _, length, name, element in sorted(used_blocks)]
    if definitions:
        add('bindings/ack/CrispTypes.def',
            ['(*$F*)', '(* ' + NOTICE + ' *)', 'DEFINITION MODULE CrispTypes;',
             'TYPE', *definitions, 'END CrispTypes.'])
    add('pascal/core/crisplib-types.p.inc', [notice, *type_section])
    add('bindings/ack/crisplib-external.p.inc', [notice, *includes])
    return files


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--check', action='store_true', help='verify checked-in output')
    args = parser.parse_args()
    files = render(json.loads(SCHEMA.read_text(), object_pairs_hook=unique_keys))
    for filename, contents in files.items():
        path = ROOT / filename
        if args.check:
            if not path.is_file() or path.read_bytes() != contents.encode('utf-8'):
                raise SystemExit(f'Stale binding: {path.relative_to(ROOT)}')
        else:
            path.write_bytes(contents.encode('utf-8'))
    print(f'{len(files)} ACK declaration files {"verified" if args.check else "generated"}')


if __name__ == '__main__':
    main()
