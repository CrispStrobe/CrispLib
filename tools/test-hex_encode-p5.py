#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Run the standalone hex encoder on Brickwright's pinned native Pascal-P5 images."""
import argparse
import hashlib
import json
from pathlib import Path
import runpy
import subprocess
import tempfile

from hex_vectors import prepare_ack_sources, vectors

ROOT = Path(__file__).resolve().parents[1]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--ackdir", type=Path, required=True, help="ACK SDK containing lib/ack/em_int")
    parser.add_argument("--images", type=Path, required=True, help="directory containing pcom.em and pint.em")
    parser.add_argument("--p5-tools", type=Path, required=True, help="Brickwright services/pascal-variants/p5")
    parser.add_argument("--cpp", default="cpp", help="GNU-compatible C preprocessor")
    parser.add_argument("--browser-cases", type=Path, help="write sources and native results for verify-browser.mjs")
    args = parser.parse_args()

    images = args.images.resolve()
    runner = args.ackdir.resolve() / "lib/ack/em_int"
    tools = args.p5_tools.resolve()
    for filename, expected in runpy.run_path(str(tools / "build.py"))["IMAGE_HASHES"].items():
        if hashlib.sha256((images / filename).read_bytes()).hexdigest() != expected:
            raise ValueError("Unqualified Pascal-P5 image: " + filename)
    native = runpy.run_path(str(tools / "verify-native.py"))
    cases = []
    with tempfile.TemporaryDirectory() as temporary:
        work = Path(temporary)
        prepare_ack_sources(work, ROOT / "tests/hex_encode-ack", vectors("hex_encode.tsv"))
        for name, path, output in [
            ("hex-vectors", work / "check.p", "HEX ENCODE OK\n"),
            ("hex-roundtrip", ROOT / "tests/hex_encode-p5/roundtrip.p", "2 0\n0 6\n00ff80\n0 3\n0 255 128\n"),
        ]:
            source = subprocess.check_output([args.cpp, "-P", "-traditional-cpp", "-nostdinc", "-undef",
                                              "-DCRISP_PASCAL_ONLY", "-I", ROOT / "pascal/core", path])
            deck = native["compile_source"](runner, images, name + ".pas", source)
            native["check_output"](native["interpret"](runner, images, deck), output.encode("ascii"))
            digest = hashlib.sha256(deck).hexdigest()
            cases.append(dict(name=name, source=source.decode("ascii"), stdout=output,
                              pcodeBytes=len(deck), pcodeSha256=digest))
            print(f"PASS {name}: {len(deck)} P-code bytes, SHA-256 {digest}")
    if args.browser_cases:
        args.browser_cases.write_text(json.dumps(cases, indent=2) + "\n")


if __name__ == "__main__":
    main()
