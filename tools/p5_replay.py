# SPDX-License-Identifier: MIT
"""Compile Pascal-P5 cases with the pinned images and export their browser oracles."""
import argparse
import hashlib
import json
from pathlib import Path
import runpy


def replay(programs):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--ackdir", type=Path, required=True)
    parser.add_argument("--images", type=Path, required=True)
    parser.add_argument("--p5-tools", type=Path, required=True)
    parser.add_argument("--browser-cases", type=Path)
    args = parser.parse_args()
    tools = args.p5_tools.resolve()
    images = args.images.resolve()
    runner = args.ackdir.resolve() / "lib/ack/em_int"
    for filename, expected in runpy.run_path(str(tools / "build.py"))["IMAGE_HASHES"].items():
        if hashlib.sha256((images / filename).read_bytes()).hexdigest() != expected:
            raise ValueError("Unexpected Pascal-P5 image: " + filename)
    native = runpy.run_path(str(tools / "verify-native.py"))
    cases = []
    for name, source, output in programs():
        deck = native["compile_source"](runner, images, name + ".pas", source.encode("ascii"))
        native["check_output"](native["interpret"](runner, images, deck), output.encode("ascii"))
        digest = hashlib.sha256(deck).hexdigest()
        cases.append(dict(name=name, source=source, stdout=output, pcodeBytes=len(deck), pcodeSha256=digest))
        print(f"PASS {name}: {len(deck)} P-code bytes, SHA-256 {digest}")
    if args.browser_cases:
        args.browser_cases.write_text(json.dumps(cases, indent=2) + "\n")
