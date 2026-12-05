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

    def test_compiled_adapter_signatures(self):
        bindings = ROOT / 'bindings/ack'
        for module, adapter in [('crc16', 'crc'), ('search', 'search'), ('sort', 'sort')]:
            with self.subTest(module=module):
                subprocess.run([os.environ.get('CC', 'clang'), '-std=c89', '-pedantic-errors',
                                '-Wall', '-Werror', '-I', str(ROOT / 'include'), '-include',
                                bindings / (module + '-abi.h'), '-fsyntax-only',
                                bindings / (adapter + '_adapter.c')], check=True)


if __name__ == '__main__':
    unittest.main()
