#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Replay bounded greatest common divisors through an installed CrispBASIC frontend."""
import argparse
import os
from pathlib import Path
import runpy
import shutil
import tempfile

from catalog_evidence import success
from gcd_vectors import gcd_cases

shared = runpy.run_path(str(Path(__file__).with_name("test-basic-logo.py")))
SDK, run, check, includes = (shared[k] for k in ("SDK", "run", "check", "INCLUDES"))
fixture = SDK / "tests/gcd-basic/check.bas"
core = SDK / "c/core/gcd.c"


def programs():
    yield "example", fixture.read_text(), [6, 3, 0, 32767, -1]
    yield "combined", (SDK / "tests/gcd-basic/combined.bas").read_text(), [3, 513]
    rows = gcd_cases()
    for start in range(0, len(rows), 8):
        group = rows[start:start + 8]
        lines = [f"{10 * i} PRINT ;FNclgcd({a},{b})"
                 for i, (a, b, _) in enumerate(group, 1)]
        yield f"vectors-{start//8+1}", "\n".join([*lines, "900 END", ""]), [expected for _, _, expected in group]
    yield "rich", ("10 PRINT ;FNclgcd(0.5,2):PRINT ;FNclgcd(2,0.5)\n"
                   "20 PRINT ;FNclgcd(65538,2):PRINT ;FNclgcd(2,65538)\n30 END\n"), [-1]*4


def prng_definition(kind):
    lines = (SDK / f"bindings/basic/prng-{kind}.bas").read_text().splitlines()
    return "".join(f"{61000 + 10*i} {line}\n" for i, line in enumerate(lines))


def browser(opts, work):
    public = work / "public"
    shutil.copytree(opts.basic / "src", public / "basic/src")
    release = work / "release"
    run(["node", opts.basic / "scripts/stage-release.mjs", "--from", opts.basic_wasm, "--out", release], work)
    runtime = public / "basic/.build/wasm"
    runtime.mkdir(parents=True)
    for name in ("crispbasic.mjs", "crispbasic.wasm"):
        shutil.copyfile(release / name, runtime / name)
    if (release / "CRISPLIB-LICENSE.txt").read_bytes() != (SDK / "LICENSE").read_bytes():
        raise RuntimeError("GCD release license differs from the supplier")
    cases = [("basic", source + (prng_definition("standalone") if name == "combined" else ""), expected, False)
             for name, source, expected in programs()]
    cases.append(("basic", '10 ON ERROR PRINT ;ERR:END\n20 PRINT ;FNclgcd(0,"bad")\n', [6], False))
    worker = runpy.run_path(str(Path(__file__).with_name("test-basic-logo-browser.py")))
    worker["run_workers"](public, cases, opts.chromium)


def replay(opts, work):
    app, generated, exe = work / "check.bas", work / "check.c", work / "check"
    cli = ["node", opts.basic / "bin/crispbasic.mjs", "compile", app, "--emit-c", "-o", generated]
    def emit(compact=False, target="native", combined=False):
        flags = ["--numeric-profile", "portable-integer"] if compact else []
        if combined:
            flags.append("--allow-crisplib-prng")
        run([*cli, "--allow-crisplib-gcd", "--target", target, *flags], work)
    if opts.basic_native:
        shim = work / "gcd.so"
        flags = ["-DCL_BBCSDL_CLANG_DISPATCH"] if opts.clang_dispatch else []
        run([opts.cc, "-std=c99", "-shared", "-fPIC", *flags, *includes,
             SDK / "bindings/basic/gcd-interpreter.c", SDK / "bindings/basic/prng-interpreter.c",
             core, SDK / "c/core/prng.c", "-o", shim], work)
        definition = (SDK / "bindings/basic/gcd-interpreter.bas").read_text()
    ack = opts.ack_sdk
    if opts.cpm_runner:
        setup = runpy.run_path(str(Path(__file__).with_name("test-search-basic-logo.py")))
        cpm = setup["cpm_model"](ack, opts.ack_boot, work)
    for name, source, expected in programs():
        combined = name == "combined"
        cores = [core, SDK / "c/core/prng.c"] if combined else [core]
        if opts.basic_native:
            app.write_text(source + definition + (prng_definition("interpreter") if combined else ""))
            check(name + " BBCSDL", [opts.basic_native, app], expected, work,
                  env=dict(os.environ, LD_PRELOAD=str(shim)))
        app.write_text(source)
        for compact in ([False] if name == "rich" else [False, True]):
            emit(compact, combined=combined)
            dialect = "c89" if compact else "c99"
            cc = [opts.cc, "-std=" + dialect, "-pedantic-errors", *includes, generated]
            if name == "example":
                run([*cc, "-lm", "-o", exe], work, reject="crisp_gcd")
            run([*cc, *cores, "-lm", "-o", exe], work)
            check(name + " " + dialect, [exe], expected, work)
        if opts.emcc:
            emit(target="wasm32-wasi", combined=combined)
            wasm = work / "app.wasm"
            run([opts.emcc, "-O2", "-sSTANDALONE_WASM=1", "-sSUPPORT_LONGJMP=wasm",
                 *includes, generated, *cores, "-lm", "-o", wasm], work)
            check(name + " WASI", ["node", "--no-warnings", SDK / "tests/basic/run-wasi.mjs", wasm], expected, work)
        if ack and name != "rich":
            models = [(m, m, ack / "lib/ack/em_int") for m in ("em22", "em44")]
            if opts.i386_runner:
                models.append(("linux386", "native", opts.i386_runner))
            if opts.cpm_runner:
                models.append((cpm, "cpm8080", opts.cpm_runner))
            for model, target, runner in models:
                emit(True, target, combined=combined)
                image = work / ("check.com" if target == "cpm8080" else "check.out")
                run([ack / "bin/ack", "-m" + model, "-.c", *includes, "-o", image, generated, *cores],
                    work, env=dict(os.environ, ACKDIR=str(ack)))
                check(name + " " + model, [runner, image], expected, work)
    if opts.basic_native:
        app.write_text('10 ON ERROR PRINT ;ERR:END\n20 PRINT ;FNclgcd(0,"bad")\n' + definition)
        check("BBCSDL type mismatch", [opts.basic_native, app], [6], work,
              env=dict(os.environ, LD_PRELOAD=str(shim)))
    app.write_text('10 PRINT ;FNclgcd(0,"bad")\n20 END\n')
    emit()
    run([opts.cc, "-std=c99", *includes, generated, core, "-lm", "-o", exe], work)
    run([exe], work, reject="type mismatch")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--basic", required=True, type=lambda p: Path(p).resolve())
    for key in ("basic-native", "basic-wasm", "chromium", "emcc", "ack-sdk", "i386-runner", "cpm-runner", "ack-boot"):
        parser.add_argument("--" + key, type=lambda p: Path(p).resolve())
    parser.add_argument("--cc", default=os.environ.get("CC", "cc"))
    parser.add_argument("--clang-dispatch", action="store_true")
    opts = parser.parse_args()
    if opts.cpm_runner and not (opts.ack_sdk and opts.ack_boot):
        parser.error("--cpm-runner needs --ack-sdk and --ack-boot")
    with tempfile.TemporaryDirectory(prefix="gcd-basic-") as tmp:
        work = Path(tmp)
        replay(opts, work)
        if opts.basic_wasm:
            browser(opts, work)
        success("crisp.gcd", "crispbasic", core, fixture, __file__)

if __name__ == "__main__":
    main()
