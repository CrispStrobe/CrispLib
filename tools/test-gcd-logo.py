#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Run GCD source with an installed CrispLogo interpreter and both C emitters."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import runpy
import shutil
import tarfile
import tempfile

from catalog_evidence import ROOT, success
from gcd_vectors import gcd_cases

shared = runpy.run_path(str(ROOT / "tools/test-basic-logo.py"))
run, check, includes = (shared[key] for key in ("run", "check", "INCLUDES"))
core = ROOT / "c/core/gcd.c"
fixture = ROOT / "tests/gcd-logo/check.lgo"
bad_input = 'print crispgcd "bad 12\n'
rich_inputs = "print crispgcd 2.5 7\nprint crispgcd 7 32768\nprint crispgcd 65542 6\n"


def programs():
    yield "procedure", fixture.read_text(), [6, 32767, 0, -1, 1, 2]

    def literal(value):
        return f"(0 - {-value})" if value < 0 else str(value)

    # Keep each generated program within the compact compiler's AST budget.
    rows = gcd_cases()
    for begin in range(0, len(rows), 12):
        chunk = rows[begin:begin + 12]
        source = "".join(f"print crispgcd {literal(a)} {literal(b)}\n" for a, b, _ in chunk)
        yield f"vectors-{begin}", source, [expected for _, _, expected in chunk]


def native(options, work):
    build = work / "build"
    run(["cmake", "-S", options.logo, "-B", build, "-DBUILD_FOR_HOST=ON",
         f"-DCRISPLIB_GCD_ROOT={ROOT}", f"-DCMAKE_C_COMPILER={options.cc}"], work)
    run(["cmake", "--build", build, "--target", "logo", "logoc", "--parallel", "4"], work)
    app, generated, exe = (work / name for name in ("check.lgo", "check.c", "check"))

    def emit(dialect, reject=None):
        run([build / "logoc", "--target", dialect, app, "-o", generated], work, reject=reject)

    def host(dialect, *, omit_core=False):
        cmd = [options.cc, "-std=" + dialect, "-pedantic-errors", *includes, generated]
        run([*cmd, *([] if omit_core else [core]), "-lm", "-o", exe], work,
            reject="crisp_gcd" if omit_core else None)

    for name, source, expected in programs():
        app.write_text(source)
        check("Logo interpreter " + name, [build / "logo", app], expected, work)
        for dialect in ("c89", "c99"):
            emit(dialect)
            if name == "procedure":
                host(dialect, omit_core=True)
            host(dialect)
            check(f"generated {dialect} {name}", [exe], expected, work)
            if dialect == "c89" and options.ack_sdk:
                sdk = options.ack_sdk
                for target in ("em22", "em44"):
                    image = work / "app.out"
                    run([sdk / "bin/ack", "-m" + target, "-.c", *includes, "-o", image, generated, core],
                        work, env=dict(os.environ, ACKDIR=str(sdk)))
                    check(f"ACK {target} {name}", [sdk / "lib/ack/em_int", image], expected, work)
            if dialect == "c99" and options.emcc:
                wasm = work / "app.wasm"
                run([options.emcc, "-std=c99", "-O2", "-sSTANDALONE_WASM=1", "-sSUPPORT_LONGJMP=wasm",
                     "-sALLOW_MEMORY_GROWTH=0", "-sINITIAL_MEMORY=2097152", "-sSTACK_SIZE=262144",
                     *includes, generated, core, "-lm", "-o", wasm], work)
                check("WASI " + name, ["node", "--no-warnings", ROOT / "tests/basic/run-wasi.mjs", wasm],
                      expected, work)

    app.write_text(rich_inputs)
    check("interpreter rejects invalid numeric inputs", [build / "logo", app], [-1, -1, -1], work)
    emit("c89", reject="exact integer")
    emit("c99")
    host("c99")
    check("rich C99 rejects invalid numeric inputs", [exe], [-1, -1, -1], work)

    app.write_text(bad_input)
    run([build / "logo", app], work, reject="doesn't like bad as input")
    for dialect in ("c89", "c99"):
        emit(dialect)
        host(dialect)
        run([exe], work, reject="expected a compact integer" if dialect == "c89" else "doesn't like bad as input")
    for args in ("2", "2 8 4"):
        app.write_text(f"print (crispgcd {args})\n")
        for dialect in ("c89", "c99"):
            emit(dialect, reject="expects two inputs")


def browser(options, work):
    consumer = work / "source"
    run(["git", "clone", "--quiet", "--no-hardlinks", options.logo, consumer], work)
    inputs = ("bindings/logo/gcd-interpreter.c", "bindings/logo/gcd-number.h", "c/core/gcd.c",
              "include/crisp/gcd.h")
    for path in (*inputs, "LICENSE"):
        dest = consumer / "core/crisplib" / path
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(ROOT / path, dest)
    runtime, archive, public = (work / name for name in ("runtime", "worker.tgz", "public"))
    run(["python3", "scripts/build_wasm.py", "--with-crisplib-gcd", "--emcc", options.emcc,
         "--work-dir", work / "link", "--output", runtime], consumer)
    receipt = json.loads((runtime / "build.json").read_text())
    hashes = {item["path"]: item["sha256"] for item in receipt["inputs"]}
    for path in inputs:
        if hashes.get("core/crisplib/" + path) != hashlib.sha256((ROOT / path).read_bytes()).hexdigest():
            raise RuntimeError(f"wrong SDK input in browser package: {path}")
    run(["python3", "scripts/package_browser.py", "build", "--runtime", runtime, "--output", archive], consumer)
    run(["python3", "scripts/package_browser.py", "verify", archive], consumer)
    with tarfile.open(archive) as package:
        package.extractall(public / "logo", filter="data")
    if (ROOT / "LICENSE").read_bytes() not in (public / "logo/README.md").read_bytes():
        raise RuntimeError("missing CrispLib MIT notice")
    cases = [("logo", source, values, False) for _, source, values in programs()]
    cases.extend([("logo", rich_inputs, [-1, -1, -1], False), ("logo", bad_input, [], True)])
    runpy.run_path(str(ROOT / "tools/test-basic-logo-browser.py"))["run_workers"](public, cases, options.chromium)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--logo", required=True, type=Path)
    parser.add_argument("--cc", default=os.environ.get("CC", "cc"))
    parser.add_argument("--ack-sdk", type=lambda path: Path(path).resolve())
    parser.add_argument("--emcc", type=lambda path: Path(path).resolve())
    parser.add_argument("--chromium", type=lambda path: Path(path).resolve())
    parser.add_argument("--browser", action="store_true")
    options = parser.parse_args()
    options.logo = options.logo.resolve()
    if options.browser and not options.emcc:
        parser.error("--browser requires --emcc")
    with tempfile.TemporaryDirectory(prefix="gcd-logo-") as tmp:
        work = Path(tmp)
        native(options, work)
        if options.browser:
            browser(options, work)
        success("crisp.gcd", "crisplogo", core, fixture, __file__)


if __name__ == "__main__":
    main()
