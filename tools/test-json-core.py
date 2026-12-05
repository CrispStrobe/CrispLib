#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Check provider provenance, C89 interoperability, token spans and bounded writes."""
import csv
import ctypes as ct
import hashlib
import itertools
import json
import os
from pathlib import Path
import subprocess
import tempfile

from catalog_evidence import ROOT, success

SOURCE = ROOT / 'c/core/json.c'
FIXTURE = ROOT / 'tests/json-c/check.c'
VENDOR = ROOT / 'vendor/jsmn'


class Token(ct.Structure):
    _fields_ = [(name, ct.c_ubyte) for name in ('kind', 'start', 'end', 'children')]


def verify_inventory():
    manifest = json.loads((VENDOR / 'provenance.json').read_text())
    approved = {'LICENSE', 'jsmn.h'}
    if manifest['license'] != 'MIT' or set(manifest['files']) != approved:
        raise ValueError('unexpected jsmn license or admitted files')
    if set(p.name for p in VENDOR.iterdir()) != approved | {'provenance.json'}:
        raise ValueError('unexpected jsmn source inventory')
    bom = json.loads((ROOT / 'licenses/jsmn.spdx.json').read_text())
    package, = bom['packages']
    shipped = {Path(f['fileName']).name: f for f in bom['files']}
    if (package['licenseDeclared'] != 'MIT' or package['licenseConcluded'] != 'MIT' or
            package['downloadLocation'] != 'git+' + manifest['upstream'] + '.git@' + manifest['revision'] or
            set(shipped) != approved):
        raise ValueError('SPDX package differs from the admission record')
    digests = []
    for name, digest in manifest['files'].items():
        content = (VENDOR / name).read_bytes()
        sha1 = hashlib.sha1(content).hexdigest()
        sha256 = hashlib.sha256(content).hexdigest()
        expected = {'SHA1': sha1, 'SHA256': sha256}
        file = shipped[name]
        checksums = {c['algorithm']: c['checksumValue'] for c in file['checksums']}
        if (sha256 != digest or file['fileName'] != './vendor/jsmn/' + name or
                file['licenseConcluded'] != 'MIT' or checksums != expected):
            raise ValueError(f'pinned source or SPDX inventory mismatch for {name}')
        digests.append(sha1)
        for patch in reversed(manifest['patches']):
            if patch['file'] == name:
                before, after = patch['original'].encode(), patch['replacement'].encode()
                if content.count(after) != patch['occurrences']:
                    raise ValueError(f'unexpected portability patch for {name}')
                content = content.replace(after, before)
        if hashlib.sha256(content).hexdigest() != manifest['upstreamFiles'][name]:
            raise ValueError(f'{name} does not reproduce the pinned upstream file')
    code = hashlib.sha1(''.join(sorted(digests)).encode()).hexdigest()
    if package['packageVerificationCode']['packageVerificationCodeValue'] != code:
        raise ValueError('incorrect SPDX package verification code')


def span_oracle(value, start=0, key=False):
    # Derive token boundaries and sizes from constructed JSON values.
    if isinstance(value, (dict, list)):
        kind, opening, closing = (1, '{', '}') if isinstance(value, dict) else (2, '[', ']')
        text = opening
        nested = []
        for i, entry in enumerate(value):
            if i:
                text += ','
            if isinstance(value, dict):
                field, tokens = span_oracle(entry, start + len(text), key=True)
                nested.extend(tokens)
                text += field + ':'
                entry = value[entry]
            child, tokens = span_oracle(entry, start + len(text))
            nested.extend(tokens)
            text += child
        text += closing
        return text, [(kind, start, start + len(text), len(value)), *nested]
    text = json.dumps(value, ensure_ascii=True)
    size = len(text)
    if isinstance(value, str):
        return text, [(3, start + 1, start + size - 1, int(key))]
    return text, [(4, start, start + size, 0)]


def check_api(lib, data, cap, expected, tokens=None):
    storage = (Token * 14)()
    ct.memset(storage, 0xa5, ct.sizeof(storage))
    first = ct.cast(ct.byref(storage, ct.sizeof(Token)), ct.POINTER(Token))
    input_buffer = ct.create_string_buffer(data)
    got = lib.cl_json_tokens(input_buffer, len(data), cap)
    parsed = lib.cl_json_parse(input_buffer, len(data), first, cap)
    if (got, parsed, input_buffer.raw) != (expected, expected, data + b'\0'):
        raise ValueError(f'count/parse mismatch {data!r}, {cap}: {got}, {parsed}, expected {expected}')
    count = max(0, expected)
    if bytes(storage[0]) != b'\xa5'*4 or bytes(storage)[4*(count+1):] != b'\xa5'*(4*(13-count)):
        raise ValueError(f'token storage changed outside the result for {data!r}')
    if count and tokens is not None:
        actual = [tuple(bytes(storage[i + 1])) for i in range(count)]
        if actual != tokens:
            raise ValueError(f'token spans differ for {data!r}: {actual}, {tokens}')


def main():
    verify_inventory()
    flags = [os.environ.get('CC', 'clang'), '-pedantic-errors', '-Wall', '-Wextra', '-Werror',
             '-I', str(ROOT / 'include')]
    with tempfile.TemporaryDirectory() as tmp:
        exe = Path(tmp) / 'fixture'
        modules = [ROOT / f'c/core/{name}.c' for name in ('crc16', 'search', 'sort', 'prng', 'hex')]
        for dialect in ('c89', 'c99', 'c11'):
            for fixture, deps in [(FIXTURE, []), (FIXTURE.with_name('combined.c'), modules)]:
                subprocess.run([*flags, '-std='+dialect, SOURCE, fixture, *deps, '-o', exe], check=True)
                subprocess.run([exe], check=True)
        obj = Path(tmp) / 'json.o'
        subprocess.run([*flags, '-std=c89', '-ffreestanding', '-O2', '-c', SOURCE, '-o', obj], check=True)
        if subprocess.check_output(['nm', '-u', obj]).strip():
            raise ValueError('freestanding JSON object has an unexpected external dependency')
        so = Path(tmp) / 'json.so'
        subprocess.run([*flags, '-std=c89', '-O2', '-shared', '-fPIC', SOURCE, '-o', so], check=True)
        lib = ct.CDLL(str(so))
        lib.cl_json_token_field.argtypes = [ct.c_void_p, ct.c_size_t, ct.c_int, ct.c_int]
        lib.cl_json_tokens.argtypes = [ct.c_void_p, ct.c_size_t, ct.c_int]
        lib.cl_json_parse.argtypes = [ct.c_void_p, ct.c_size_t, ct.POINTER(Token), ct.c_int]
        with (ROOT / 'tests/vectors/json.tsv').open() as f:
            vectors = list(csv.DictReader(f, delimiter='\t'))
        for row in vectors:
            check_api(lib, bytes.fromhex(row['source_hex']), int(row['capacity']), int(row['result']))
        leaves = (None, False, True, 0, -12, 1.25, '', 'a\\b', 'a"b', '\n', 'é', [], {})
        cases = 0
        for left, right in itertools.product(leaves, repeat=2):
            for value in ([left, right], {'a': left, 'b': [right]}, [{'x': left}, right]):
                text, tokens = span_oracle(value)
                data = text.encode('ascii')
                for index, token in enumerate(tokens):
                    fields = tuple(lib.cl_json_token_field(data, len(data), index, k) for k in range(4))
                    if fields != token:
                        raise ValueError(f'field lookup disagrees at token {index} in {text!r}')
                if lib.cl_json_token_field(data, len(data), len(tokens), 0) != -4:
                    raise ValueError('out-of-bounds token index accepted')
                for cap in range(13):
                    expected = len(tokens) if len(tokens) <= cap else -3
                    check_api(lib, data, cap, expected, tokens)
                    cases += 1
    success('crisp.json', 'c', SOURCE, FIXTURE, __file__)
    print(f'{len(vectors)} shared vectors and {cases} independent capacity/span cases passed')


if __name__ == '__main__':
    main()
