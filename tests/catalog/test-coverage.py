#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Regression tests for metadata-only additions and mislabeled execution evidence."""
import copy
import json
from pathlib import Path
import runpy
import shutil
import sys
import tempfile
import unittest


SDK = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(SDK / 'tools'))
checker = runpy.run_path(str(SDK / 'tools/check-catalog.py'))


class CoverageTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.file = self.root / 'abi/modules/crc16.json'
        self.module = json.loads((SDK / 'abi/modules/crc16.json').read_text())
        paths = {'abi/modules/crc16.json', self.module['source'],
                 str(Path(self.module['includeDirectory']) / self.module['header'])}
        for row in self.module['consumers'].values():
            paths.update([row['replay'], row['fixture']])
        for path in paths:
            target = self.root / path
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(SDK / path, target)
        self.rows = checker['catalog'](self.root)['crisp.crc16']
        self.evidence = self.root / 'evidence.jsonl'
        self.evidence.write_text(json.dumps(self.rows['c']) + '\n')

    def verify(self):
        checker['verify'](checker['catalog'](self.root), self.evidence, {'c'})

    def test_passing_row_and_missing_consumer(self):
        self.verify()
        with self.assertRaisesRegex(ValueError, 'Missing successful replay'):
            checker['verify'](checker['catalog'](self.root), self.evidence, {'c', 'cowgol'})

    def test_metadata_alone_cannot_admit_a_second_module(self):
        extra = dict(self.module, id='crisp.second')
        (self.file.parent / 'second.json').write_text(json.dumps(extra))
        with self.assertRaisesRegex(ValueError, 'crisp.second/c'):
            self.verify()

    def test_duplicate_module_id(self):
        (self.file.parent / 'copy.json').write_text(json.dumps(self.module))
        with self.assertRaisesRegex(ValueError, 'duplicate module ID'):
            self.verify()

    def test_wrong_fixture_fails_even_when_the_file_exists(self):
        swapped = copy.deepcopy(self.module)
        swapped['consumers']['c']['fixture'] = self.rows['pascal']['fixture']['path']
        self.file.write_text(json.dumps(swapped))
        with self.assertRaisesRegex(ValueError, 'stale replay'):
            self.verify()

    def test_delegated_provider_and_vector_changes_invalidate_evidence(self):
        dependency = self.root / 'bindings/standalone.p'
        dependency.parent.mkdir(exist_ok=True)
        dependency.write_text('original')
        vectors = self.root / 'vectors.tsv'
        vectors.write_text('1\t171')
        manifest = self.root / 'abi/qualification/crisp.crc16.json'
        manifest.parent.mkdir()
        manifest.write_text(json.dumps({'common': ['vectors.tsv'], 'consumers': {
            name: ['bindings/standalone.p'] if name == 'pascal' else []
            for name in self.module['consumers']}}))
        self.module['qualificationInputs'] = manifest.relative_to(self.root).as_posix()
        self.file.write_text(json.dumps(self.module))
        records = checker['catalog'](self.root)
        self.evidence.write_text(json.dumps(records['crisp.crc16']['pascal']))
        checker['verify'](records, self.evidence, {'pascal'})
        for path in (dependency, vectors):
            original = path.read_text()
            path.write_text('changed')
            with self.assertRaisesRegex(ValueError, 'stale replay'):
                checker['verify'](checker['catalog'](self.root), self.evidence, {'pascal'})
            path.write_text(original)
        # Removing a dependency from the manifest also invalidates its old receipt.
        meta = json.loads(manifest.read_text())
        meta['consumers']['pascal'] = []
        manifest.write_text(json.dumps(meta))
        with self.assertRaisesRegex(ValueError, 'stale replay'):
            checker['verify'](checker['catalog'](self.root), self.evidence, {'pascal'})

    def test_changed_provider_invalidates_evidence(self):
        with (self.root / self.module['source']).open('a') as out:
            out.write('\n')
        with self.assertRaisesRegex(ValueError, 'stale replay'):
            self.verify()


if __name__ == '__main__':
    unittest.main()
