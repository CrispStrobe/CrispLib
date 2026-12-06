#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Reconstruct the ACK #172 qualification package from the frozen release and candidate sources."""
import argparse
import hashlib
import json
from pathlib import Path
from zipfile import ZipFile

RELEASE_ZIP = 'b51baf6255c9ad109d5eb6b17d78609347e2296557c4e1c127880a7b95794ca8'
CANDIDATE_MANIFEST = '5522d379ddb525e30e27bb6d7ae80984e3249df6135b246be1bf67cb32d078a9'


def sha(data):
    return hashlib.sha256(data).hexdigest()


def stage(archive, checkout, destination):
    if sha(archive.read_bytes()) != RELEASE_ZIP:
        raise ValueError('Expected the pinned ACK 734ac299 Wasm release ZIP')
    with ZipFile(archive) as package:
        manifest = json.loads(package.read('manifest.json'))
        target = json.loads((checkout / 'wasm/targets.json').read_bytes())['targets']['em44']
        em44 = manifest['capabilities']['targetDetails']['em44']
        for capability in ('pascalConsoleProfile', 'pascalCProviderVersion'):
            em44[capability] = target[capability]
        replacements = {}
        for entry in manifest['files']:
            name = entry['path']
            if name in ('ack.mjs', 'runtime.mjs'):
                content = (checkout / 'wasm' / name).read_bytes()
                entry.update(bytes=len(content), sha256=sha(content))
                replacements[name] = content
        manifest_bytes = json.dumps(manifest).encode()
        if sha(manifest_bytes) != CANDIDATE_MANIFEST:
            raise ValueError('Candidate source differs from the qualified ACK #172 inputs')
        # All inputs are checked before creating the isolated test install.
        destination.mkdir(parents=True, exist_ok=False)
        package.extractall(destination)
        for name, content in replacements.items():
            (destination / name).write_bytes(content)
        (destination / 'manifest.json').write_bytes(manifest_bytes)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('release_zip', type=Path)
    parser.add_argument('ack_checkout', type=Path)
    parser.add_argument('destination', type=Path)
    args = parser.parse_args()
    stage(args.release_zip, args.ack_checkout, args.destination)
