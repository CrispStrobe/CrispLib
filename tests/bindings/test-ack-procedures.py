#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Reject unsupported ABI shapes and compile generated C declarations against real adapters."""
import copy
import json
import os
from pathlib import Path
import runpy
import subprocess
import sys
import unittest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / 'tools'))
generator = runpy.run_path(str(ROOT / 'tools/generate-ack-bindings.py'))


class Declarations(unittest.TestCase):
    def test_unsupported_shapes(self):
        schema = json.loads(generator['SCHEMA'].read_text())
        for bad in (['key', 'i64', 'in'], ['key', 'i16', 'out']):
            with self.subTest(bad=bad):
                modified = copy.deepcopy(schema)
                modified['modules']['search']['procedures']['clsearch'][2] = bad
                with self.assertRaisesRegex(ValueError, 'invalid parameter'):
                    generator['render'](modified)

    def test_block_length_fits_all_machine_integers(self):
        schema = json.loads(generator['SCHEMA'].read_text())
        for length in (True, 0, 32768):
            with self.subTest(length=length):
                schema['modules']['json']['blockLength'] = length
                with self.assertRaisesRegex(ValueError, 'invalid block length'):
                    generator['render'](schema)

    def test_scalar_function_uses_native_integer_abi(self):
        schema = json.loads(generator['SCHEMA'].read_text())
        schema['modules']['prng']['functions']['clprngnext']['type'] = 'unsigned'
        with self.assertRaisesRegex(ValueError, 'unsupported scalar function signature'):
            generator['render'](schema)

    def test_duplicate_keys_and_reserved_names(self):
        with self.assertRaisesRegex(ValueError, 'Duplicate JSON key'):
            json.loads('{"clsort": [], "clsort": []}', object_pairs_hook=generator['unique_keys'])
        schema = json.loads(generator['SCHEMA'].read_text())
        for name in ('var', 'int', 'MODULE'):
            with self.subTest(name=name):
                schema['modules']['sort']['procedures']['clsort'][0][0] = name
                with self.assertRaisesRegex(ValueError, 'Invalid ACK identifier'):
                    generator['render'](schema)

    def test_pascal_declaration_names_share_one_scope(self):
        schema = json.loads(generator['SCHEMA'].read_text())
        schema['modules']['sort']['block'][0] = 'ClSearchData'
        with self.assertRaisesRegex(ValueError, 'Duplicate Pascal declaration'):
            generator['render'](schema)

    def test_compiled_adapter_signatures(self):
        bindings = ROOT / 'bindings/ack'
        for module, adapter in [('crc16', 'crc'), ('hex', 'hex'), ('json', 'json'), ('ini', 'ini'), ('search', 'search'), ('sort', 'sort'), ('prng', 'prng'), ('q8', 'q8')]:
            with self.subTest(module=module):
                subprocess.run([os.environ.get('CC', 'clang'), '-std=c89', '-pedantic-errors',
                                '-Wall', '-Werror', '-I', str(ROOT / 'include'), '-include',
                                bindings / (module + '-abi.h'), '-fsyntax-only',
                                bindings / (adapter + '_adapter.c')], check=True)


if __name__ == '__main__':
    unittest.main()
