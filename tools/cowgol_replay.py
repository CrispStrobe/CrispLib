#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Compile and execute a Cowgol consumer against the selected CrispLib provider."""
import argparse
import os
from dataclasses import dataclass
from pathlib import Path
import subprocess
import sys
import tempfile

from catalog_evidence import success


ROOT = Path(__file__).resolve().parents[1]
BINDINGS = ROOT / "bindings/cowgol"
CGEN_FLAGS = ["-std=gnu99", "-fno-strict-aliasing", "-fwrapv", "-O1"]


@dataclass(frozen=True)
class Module:
    name: str
    source: Path
    fixture: Path
    header: str
    symbol: str
    expected: bytes
    extra_cases: str = ""


@dataclass(frozen=True)
class CombinedFixture:
    fixture: Path
    expected: bytes
    companions: tuple[tuple[Path, str], ...]  # additional (C source, public header) pairs


def run(command, directory, env=None):
    process = subprocess.run(command, cwd=directory, env=env, capture_output=True,
                             timeout=180)
    if process.returncode:
        sys.stderr.buffer.write(process.stdout + process.stderr)
        raise SystemExit(f"{command[0]} exited {process.returncode}")
    return process.stdout


def check_missing_provider(command, work, symbol, env=None):
    process = subprocess.run(command, cwd=work, env=env, capture_output=True, timeout=180)
    if process.returncode == 0 or symbol.encode() not in process.stdout + process.stderr:
        raise SystemExit(f"Linking without the provider should report the missing {symbol}")


def cgen(module, args, work, application, companions):
    generated = work / "main.c"
    run([sys.executable, args.cowgol / "bin/cowgol", "--emit", "c",
         "-I", BINDINGS / "cgen", "-o", generated, application], work)
    wasm = args.route == "wasm"
    compiler = args.emcc if wasm else args.cc
    alignment_flags = ["-fsanitize=alignment", "-fsanitize-trap=alignment"] if args.sanitize_alignment else []
    objects = []
    link = [compiler, *alignment_flags, *CGEN_FLAGS, "-I", ROOT / "include"]
    for source, header in ((module.source, module.header), *companions):
        provider = work / (source.stem + ".o")
        run([compiler, *alignment_flags, "-std=c89", "-pedantic-errors", "-O2", "-fno-strict-aliasing",
             "-I", ROOT / "include", "-c", source, "-o", provider], work)
        link.extend(["-include", header])
        objects.append(provider)
    binary = work / ("fixture.js" if wasm else "fixture")
    check_missing_provider([*link, generated, *objects[1:], "-o", binary], work, module.symbol)
    run([*link, generated, *objects, "-o", binary], work)
    return run([args.node, binary] if wasm else [binary], work)


def em(module, args, work, application, companions):
    target = args.route.removesuffix("-wasm")
    model = "em22" if target in ("em22", "cpm", "msdos86") else "em44"
    ack = args.ack / "bin/ack"
    env = {**os.environ, "ACKDIR": str(args.ack)}
    # Compile C separately so ACK resolves the real public headers and the
    # Cowgol driver consumes the exact compact module produced for its model.
    objects = []
    for source, _ in ((module.source, module.header), *companions):
        provider = work / (source.stem + ".k")
        run([ack, "-m" + target, "-c.k", "-I" + str(ROOT / "include"),
             "-o", provider, source], work, env)
        objects.append(provider)
    binary = work / "fixture"
    link = [sys.executable, args.cowgol / "scripts/build-em.py",
            "--model", model, "--target", target, "--ack", ack, "-I", BINDINGS / model]
    for provider in objects[1:]:
        link.extend(["--link", provider])
    check_missing_provider([*link, "-o", binary, application], work, module.symbol, env)
    run([*link, "--link", objects[0], "-o", binary, application], work, env)
    if args.route.endswith("-wasm"):
        return run([args.node, ROOT / "tests/ack/run-em.mjs", args.runner_package, binary], work)
    if args.route == "linux386":
        command = [args.qemu_i386, binary] if args.qemu_i386 else [binary]
        return run(command, work, env)
    if args.route == "msdos86":
        return run([args.node, ROOT / "tests/cowgol/run-dos.mjs", args.brickwright_gui, binary], work)
    if args.route == "cpm":
        return run([args.node, ROOT / "tests/cowgol/run-cpm.mjs", args.runner_package, binary], work)
    return run([args.ack / "lib/ack/em_int", binary], work, env)


def replay(module, entrypoint, *, combined=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("route", choices=["cgen", "wasm", "em44", "em22", "linux386", "cpm", "msdos86",
                                          "em44-wasm", "em22-wasm"])
    parser.add_argument("--cowgol", type=Path, required=True, help="extracted Cowgol desktop SDK for cgen/wasm, source checkout for EM")
    parser.add_argument("--cc", default="clang", help="host C compiler for Cowgol Cgen")
    parser.add_argument("--sanitize-alignment", action="store_true",
                        help="trap on misaligned accesses in the native Cgen consumer and C provider (Clang)")
    parser.add_argument("--ack", type=Path, help="ACK installation with bin/ack")
    parser.add_argument("--qemu-i386", help="user-mode runner when i386 ELF execution is unavailable")
    parser.add_argument("--runner-package", "--cpm-package", type=Path, help="Brickwright static/ack-wasm-cpm directory")
    parser.add_argument("--brickwright-gui", type=Path, help="Brickwright overlay/scratch-gui with bw-board installed")
    parser.add_argument("--emcc", default="emcc")
    parser.add_argument("--node", default="node")
    args = parser.parse_args()
    args.cowgol = args.cowgol.resolve()
    if args.sanitize_alignment and args.route != "cgen":
        parser.error("--sanitize-alignment applies to the native Cgen route")
    uses_em = args.route not in ("cgen", "wasm")
    if uses_em:
        if args.ack is None:
            parser.error("EM routes require --ack")
        args.ack = args.ack.resolve()
    if args.route == "cpm" or args.route.endswith("-wasm"):
        if args.runner_package is None:
            parser.error(f"{args.route} needs --runner-package")
        args.runner_package = args.runner_package.resolve()
    if args.route == "msdos86":
        if args.brickwright_gui is None:
            parser.error("msdos86 needs --brickwright-gui")
        args.brickwright_gui = args.brickwright_gui.resolve()
    with tempfile.TemporaryDirectory(prefix="crisplib-cowgol-") as temporary:
        work = Path(temporary)
        application = module.fixture
        if module.extra_cases:
            application = work / module.fixture.name
            application.write_text(module.fixture.read_text() + "\n" + module.extra_cases)
        execute = em if uses_em else cgen
        fixtures = [(application, module.expected, ())]
        if combined:
            fixtures.append((combined.fixture, combined.expected, combined.companions))
        for fixture, expected, companions in fixtures:
            output = execute(module, args, work, fixture, companions)
            if args.route in ("cpm", "msdos86"):
                expected = expected.replace(b"\n", b"\r\n")
            if output != expected:
                raise SystemExit(f"{args.route}/{fixture.name}: expected {expected!r}, got {output!r}")
            print(f"Cowgol {args.route} {fixture.name}: {output.decode().splitlines()}")
    success(module.name, "cowgol", module.source, module.fixture, entrypoint)
