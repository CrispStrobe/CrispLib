#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Qualify inih's admitted files, bounded C ABI, guarded writes and known values."""
import csv
import ctypes as ct
import hashlib
import itertools
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile

from catalog_evidence import ROOT, success

VENDOR = ROOT / 'vendor/inih'
SOURCE = ROOT / 'c/core/ini.c'
FIXTURE = ROOT / 'tests/ini-c/check.c'
REVISION = '611ab51f8dd7ec583543815b0de693495045fbf8'


def digest(path, algorithm='sha256'):
    return hashlib.new(algorithm, path.read_bytes()).hexdigest()


def check_admission(work):
    manifest = json.loads((VENDOR / 'provenance.json').read_text())
    names = {'ini.c', 'ini.h', 'LICENSE.txt'}
    patch = VENDOR / 'freestanding.patch'
    if (manifest['revision'] != REVISION or manifest['license'] != 'BSD-3-Clause'
            or manifest['runtimeDependencies'] != [] or set(manifest['files']) != names
            or set(manifest['upstreamFiles']) != names or digest(patch) != manifest['patchSha256']
            or set(p.name for p in VENDOR.iterdir()) != names | {patch.name, 'provenance.json'}):
        raise ValueError('unexpected inih admission record')
    bom = json.loads((ROOT / 'licenses/inih.spdx.json').read_text())
    pkg, = bom['packages']
    if (pkg['licenseDeclared'] != manifest['license'] or pkg['licenseConcluded'] != manifest['license']
            or pkg['downloadLocation'] != 'git+' + manifest['upstream'] + '.git@' + REVISION):
        raise ValueError('SPDX package differs from reviewed source/license')
    files = {row['fileName']: row for row in bom['files']}
    if set(files) != {'./vendor/inih/' + n for n in names}:
        raise ValueError('SPDX file set differs from admission')
    hashes = []
    for n in sorted(names):
        path = VENDOR / n
        sha1 = digest(path, 'sha1')
        sha256 = digest(path)
        row = files['./vendor/inih/' + n]
        checksums = {c['algorithm']: c['checksumValue'] for c in row['checksums']}
        if (row['licenseConcluded'] != manifest['license'] or sha256 != manifest['files'][n]
                or checksums != {'SHA1': sha1, 'SHA256': sha256}):
            raise ValueError('unexpected shipped file or license: ' + n)
        hashes.append(sha1)
        shutil.copyfile(path, work / n)
    verified = hashlib.sha1(''.join(sorted(hashes)).encode()).hexdigest()
    if pkg['packageVerificationCode']['packageVerificationCodeValue'] != verified:
        raise ValueError('SPDX package verification code differs')
    subprocess.run(['git', 'apply', '--reverse', '--unsafe-paths', '--directory', str(work),
                    str(patch)], cwd=work, check=True)
    for n in names:
        if digest(work / n) != manifest['upstreamFiles'][n]:
            raise ValueError('pristine upstream digest differs: ' + n)


def check_lookup(lib, source, capacity, expected, value=b''):
    input_buf = ct.create_string_buffer(source)
    storage = (ct.c_ubyte * 130)(*([203] * 130))
    result = lib.cl_ini_lookup(input_buf, len(source), ct.byref(storage, 1), capacity)
    if result != expected or input_buf.raw != source + b'\0':
        raise ValueError(f'lookup {source!r} cap={capacity}: expected {expected}, got {result}')
    wanted = bytearray([203] * 130)
    if result >= 0:
        wanted[1:1+result] = value
        for i, b in enumerate(value):
            if lib.cl_ini_field(input_buf, len(source), capacity, i) != b:
                raise ValueError(f'wrong byte at {i} for {source!r}')
        if lib.cl_ini_field(input_buf, len(source), capacity, result) != -4:
            raise ValueError('past-end value index accepted')
    if bytes(storage) != wanted or lib.cl_ini_field(input_buf, len(source), capacity, -1) != expected:
        raise ValueError(f'guard, contents or length mismatch for {source!r}')


def exercise(lib):
    with (ROOT / 'tests/vectors/ini-lookup.tsv').open() as f:
        shared = list(csv.DictReader(f, delimiter='\t'))
    for row in shared:
        data = bytes.fromhex(row['request_hex'])
        result = lib.cl_ini_field(data, len(data), int(row['capacity']), int(row['field']))
        if result != int(row['expected']):
            raise ValueError(f"{row['name']}: expected {row['expected']}, got {result}")

    cases = 0
    # Construct documents from a known value, varying syntax, duplicate and unrelated entries.
    for sec, key, val, sep, eol in itertools.product(
            (b'', b's', b's e c'), (b'x', b'k 1'), (b'', b'0', b'blue', b'v#x', b'q;r'),
            (b'=', b' : '), (b'\n', b'\r\n')):
        query = sec + b'\n' + key + b'\n'
        section_line = [b'[' + sec + b']'] if sec else []
        doc = eol.join([b'# heading', *section_line, key + sep + val + b'   ; trailing',
                        key + b'=later', b'[other]', key + b'=other'])
        for cap in sorted({0, max(0, len(val)-1), len(val), 127}):
            check_lookup(lib, query + doc, cap, len(val) if cap >= len(val) else -3, val)
            cases += 1
        check_lookup(lib, query + doc + eol + b'broken', 127, -1)
        check_lookup(lib, b'?\n' + key + b'\n' + doc, 127, -2)
        cases += 2

    for char in range(256):
        if char not in (9, 10, 13) and not 32 <= char <= 126:
            check_lookup(lib, b'\nx\nx=yes\n#' + bytes([char]), 3, -1)
            cases += 1
    key = b'k' * 31
    section = b's' * 31
    check_lookup(lib, section + b'\nx\n[' + section + b']\nx=ok', 2, 2, b'ok')
    check_lookup(lib, b'\n' + key + b'\n' + key + b'=ok', 2, 2, b'ok')
    for doc in (b'x=yes\n[' + section + b's]', b'x=yes\n' + key + b'k=',
                b'x=yes\n=bad', b'x=yes\n continuation'):
        check_lookup(lib, b'\nx\n' + doc, 3, -1)
    value = b'a' * 122
    check_lookup(lib, b'\nx\nx=' + value, 122, 122, value)
    check_lookup(lib, b'\nx\nx=' + value, 121, -3)
    check_lookup(lib, b'\nx\nx=' + value + b'z', 127, -4)
    return len(shared), cases + 9


def main():
    cc = os.environ.get('CC', 'clang')
    flags = [cc, '-pedantic-errors', '-Wall', '-Wextra', '-Werror', '-I', str(ROOT / 'include')]
    with tempfile.TemporaryDirectory() as temp:
        work = Path(temp)
        check_admission(work)
        for dialect in ('c89', 'c99', 'c11'):
            for fixture in (FIXTURE, FIXTURE.with_name('combined.c')):
                sources = [SOURCE]
                if fixture.name == 'combined.c':
                    sources += [ROOT / f'c/core/{n}.c' for n in ('crc16','search','sort','prng','hex','json')]
                exe = work / 'check'
                subprocess.run([*flags, '-std='+dialect, fixture, *sources, '-o', exe], check=True)
                subprocess.run([exe], check=True)
        obj = work / 'ini.o'
        subprocess.run([*flags, '-std=c89', '-O2', '-ffreestanding', '-c', SOURCE, '-o', obj], check=True)
        if subprocess.check_output(['nm', '-u', obj]).strip():
            raise ValueError('freestanding INI provider has unresolved dependencies')
        so = work / 'ini.so'
        subprocess.run([*flags, '-std=c89', '-O2', '-fPIC', '-shared', SOURCE, '-o', so], check=True)
        lib = ct.CDLL(str(so))
        lib.cl_ini_field.argtypes = [ct.c_void_p, ct.c_int, ct.c_int, ct.c_int]
        lib.cl_ini_lookup.argtypes = [ct.c_void_p, ct.c_int, ct.c_void_p, ct.c_int]
        vectors, cases = exercise(lib)
    success('crisp.ini', 'c', SOURCE, FIXTURE, __file__)
    print(f'INI passed {vectors} shared vectors and {cases} guarded lookup cases')


if __name__ == '__main__':
    main()
