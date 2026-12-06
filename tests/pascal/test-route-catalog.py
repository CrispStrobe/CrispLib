#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Regression checks for admission and identity of the two EM44 supplier routes."""
import hashlib
import json
from pathlib import Path
import shutil
import sys
import tempfile
import unittest

SDK = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(SDK / 'tools'))
from catalog_evidence import file_record
from pascal_routes import INDEX, catalog, verify_image


class RouteTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.index = json.loads((SDK / INDEX).read_text())
        self.mixed = self.index['routes'][0]
        paths = {INDEX, 'abi/modules/crc16.json'}
        for row in self.index['routes']:
            path = row['descriptor']['path']
            paths.update([path, row['report']['path'], *json.loads((SDK / path).read_bytes())['inputs']])
        for path in paths:
            dest = self.root / path
            dest.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(SDK / path, dest)

    def run_catalog(self):
        (self.root / INDEX).write_text(json.dumps(self.index))
        return catalog(self.root)

    def descriptor(self, row, change):
        path = row['descriptor']['path']
        data = json.loads((self.root / path).read_bytes())
        data.update(change)
        (self.root / path).write_text(json.dumps(data))
        row['descriptor'] = file_record(self.root, path)

    def test_real_catalog_and_deterministic_order(self):
        rows = self.run_catalog()
        self.assertEqual(list(rows), sorted(row['id'] for row in self.index['routes']))
        self.assertEqual(len(rows), 2)
        self.index['routes'].reverse()
        self.assertEqual(list(self.run_catalog().items()), list(rows.items()))

    def test_schema_versions(self):
        for version in (2, True):
            with self.subTest(version=version), self.assertRaisesRegex(ValueError, 'index'):
                self.index['schemaVersion'] = version
                self.run_catalog()
        self.index['schemaVersion'] = 1
        self.descriptor(self.mixed, {'schemaVersion': True})
        with self.assertRaisesRegex(ValueError, 'schema'):
            self.run_catalog()

    def test_missing_or_duplicate_route_id(self):
        valid_id = self.mixed['id']
        for value in (None, ''):
            with self.subTest(value=value), self.assertRaisesRegex(ValueError, 'route ID'):
                self.mixed['id'] = value
                self.run_catalog()
        self.mixed['id'] = valid_id
        self.index['routes'].append(self.mixed)
        with self.assertRaisesRegex(ValueError, 'duplicate Pascal route ID'):
            self.run_catalog()

    def test_id_must_identify_its_descriptor(self):
        self.mixed['id'] = 'wrong-route'
        with self.assertRaisesRegex(ValueError, 'differs from descriptor identity'):
            self.run_catalog()

    def test_aliased_identity_and_unlisted_descriptor(self):
        rows = self.index['routes']
        rows.append(dict(self.mixed, id='another-name'))
        with self.assertRaisesRegex(ValueError, 'differs from descriptor identity'):
            self.run_catalog()
        rows.pop()
        rows.remove(self.mixed)
        with self.assertRaisesRegex(ValueError, 'directory disagree'):
            self.run_catalog()

    def test_stale_descriptor_report_or_source(self):
        for field in ('descriptor', 'report'):
            original = self.mixed[field]['sha256']
            self.mixed[field]['sha256'] = '0' * 64
            with self.subTest(field=field), self.assertRaisesRegex(ValueError, 'stale ' + field):
                self.run_catalog()
            self.mixed[field]['sha256'] = original
        self.descriptor(self.mixed, {'sourceSha256': 'a' * 64})
        with self.assertRaisesRegex(ValueError, 'Composed checksum.p'):
            self.run_catalog()

    def test_changed_provider_source(self):
        (self.root / 'c/core/crc16.c').write_text('changed')
        with self.assertRaisesRegex(ValueError, 'Stale Pascal package input: c/core/crc16.c'):
            self.run_catalog()

    def test_foreign_provider_needs_named_abi_and_source_request(self):
        original = self.mixed['descriptor'].copy()
        path = original['path']
        for changes, diagnostic in (({'foreignAbi': 'c89'}, 'foreign ABI'),
                                    ({'foreignAbi': None}, 'foreign ABI'),
                                    ({'compilerRequest': {}}, 'compiler request'),
                                    ({'compilerFiles': {}}, 'compiler request'),
                                    ({'abiMajor': True}, 'module ABI'),
                                    ({'module': 'crisp.unknown'}, 'unknown module'),
                                    ({'target': 'em22'}, 'execution model')):
            with self.subTest(changes=changes), self.assertRaisesRegex(ValueError, diagnostic):
                self.descriptor(self.mixed, changes)
                self.run_catalog()
            shutil.copyfile(SDK / path, self.root / path)
            self.mixed['descriptor'] = original

    def test_standalone_requires_explicit_foreign_abi_and_no_c_inputs(self):
        row = self.index['routes'][1]
        path = row['descriptor']['path']
        data = json.loads((self.root / path).read_bytes())
        del data['foreignAbi']
        (self.root / path).write_text(json.dumps(data))
        row['descriptor'] = file_record(self.root, path)
        with self.assertRaisesRegex(ValueError, 'foreign ABI'):
            self.run_catalog()
        self.descriptor(row, {'foreignAbi': None, 'compilerFiles': {}})
        with self.assertRaisesRegex(ValueError, 'foreign compiler inputs'):
            self.run_catalog()

    def test_unqualified_host(self):
        self.mixed['executionHosts'] = ['brickwright-javascript']
        with self.assertRaisesRegex(ValueError, 'runner'):
            self.run_catalog()

    def test_actual_image_requires_size_and_hash(self):
        data = b'fixture'
        row = dict(self.mixed, imageBytes=len(data), imageSha256=hashlib.sha256(data).hexdigest())
        verify_image(row, data)
        for changed in (data[:-1], data.upper()):
            with self.assertRaisesRegex(ValueError, 'linked image'):
                verify_image(row, changed)


if __name__ == '__main__':
    unittest.main()
