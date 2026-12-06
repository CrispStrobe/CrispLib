#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Replay ceiling division through the Logo interpreter and its C and JavaScript targets."""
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
from ceildiv_vectors import cases as vector_cases

shared = runpy.run_path(str(ROOT / "tools/test-basic-logo.py"))
run, check, includes = (shared[key] for key in ("run", "check", "INCLUDES"))
core = ROOT / "c/core/ceildiv.c"
fixture = ROOT / "tests/ceildiv-logo/check.lgo"
composition = ("batching", (ROOT / "tests/ceildiv-logo/combined.lgo").read_text(), [256, 16])
checksum = ("crc16", composition[1] + "print clcrc16hi 255 255 :batches\nprint clcrc16lo 255 255 :batches\n",
            [256, 16, 243, 193])
bad_input = 'print clceildiv "bad 12\n'
rich_inputs = "print clceildiv 2.5 7\nprint clceildiv 7 32768\nprint clceildiv 65542 6\nprint clceildiv 2 0.5\n"


def programs():
    yield "procedure", fixture.read_text(), [0, 1, 2, 32767, 1, -1, -1]

    def literal(value):
        return f"(0 - {-value})" if value < 0 else str(value)

    # Keep each generated program within the compact compiler's AST budget.
    rows = vector_cases()
    for begin in range(0, len(rows), 12):
        chunk = rows[begin:begin + 12]
        source = "".join(f"print clceildiv {literal(a)} {literal(b)}\n" for a, b, _ in chunk)
        yield f"vectors-{begin}", source, [expected for _, _, expected in chunk]


def native(options, work):
    build = work / "build"
    run(["cmake", "-S", options.logo, "-B", build, "-DBUILD_FOR_HOST=ON",
         f"-DCRISPLIB_CEILDIV_ROOT={ROOT}", f"-DCRISPLIB_ROOT={ROOT}", f"-DCMAKE_C_COMPILER={options.cc}"], work)
    run(["cmake", "--build", build, "--target", "logo", "logoc", "--parallel", "4"], work)
    app, generated, exe = (work / name for name in ("check.lgo", "check.c", "check"))

    def emit(dialect, reject=None):
        run([build / "logoc", "--target", dialect, app, "-o", generated], work, reject=reject)

    def host(dialect, providers=(core,), *, omit_core=False):
        cmd = [options.cc, "-std=" + dialect, "-pedantic-errors", *includes, generated]
        run([*cmd, *([] if omit_core else providers), "-lm", "-o", exe], work,
            reject="cl_ceildiv" if omit_core else None)

    models = []
    if options.ack_sdk:
        sdk = options.ack_sdk
        models = [(model, sdk / "lib/ack/em_int") for model in ("em22", "em44")]
        if options.i386_runner:
            models.append(("linux386", options.i386_runner))
        if options.cpm_runner:
            prepare = runpy.run_path(str(ROOT / "tools/test-search-basic-logo.py"))["cpm_model"]
            models.append((prepare(sdk, options.ack_boot, work), options.cpm_runner))

    module = work / "app.mjs"
    run_js = ["node", "--input-type=module", "-e",
              "import {runLogo} from './app.mjs'; process.exitCode = runLogo({"
              "write: text => process.stdout.write(text), diagnostic: e => console.error(e.message)});"]

    def javascript(expected):
        run([build / "logoc", "--target", "js", app, "-o", module], work)
        check("standalone JavaScript", run_js, expected, work)

    for name, source, expected in (*programs(), composition, checksum):
        providers = (core, ROOT / "c/core/crc16.c") if name == "crc16" else (core,)
        app.write_text(source)
        check("Logo interpreter " + name, [build / "logo", app], expected, work)
        if name != "crc16":
            javascript(expected)
        for dialect in ("c89", "c99"):
            emit(dialect)
            if name == "procedure":
                host(dialect, omit_core=True)
            host(dialect, providers)
            check(f"generated {dialect} {name}", [exe], expected, work)
            if dialect == "c89":
                for target, runner in models:
                    image = work / ("app.com" if target.startswith("cpm") else "app.out")
                    run([sdk / "bin/ack", "-m" + target, "-.c", *includes, "-o", image, generated, *providers],
                        work, env=dict(os.environ, ACKDIR=str(sdk)))
                    check(f"ACK {target} {name}", [runner, image], expected, work)
            if dialect == "c99" and options.emcc:
                wasm = work / "app.wasm"
                run([options.emcc, "-std=c99", "-O2", "-sSTANDALONE_WASM=1", "-sSUPPORT_LONGJMP=wasm",
                     "-sALLOW_MEMORY_GROWTH=0", "-sINITIAL_MEMORY=2097152", "-sSTACK_SIZE=262144",
                     *includes, generated, *providers, "-lm", "-o", wasm], work)
                check("WASI " + name, ["node", "--no-warnings", ROOT / "tests/basic/run-wasi.mjs", wasm],
                      expected, work)

    app.write_text(rich_inputs)
    check("interpreter rejects invalid numeric inputs", [build / "logo", app], [-1] * 4, work)
    javascript([-1] * 4)
    emit("c89", reject="exact integer")
    emit("c99")
    host("c99")
    check("rich C99 rejects invalid numeric inputs", [exe], [-1] * 4, work)

    app.write_text(bad_input)
    run([build / "logo", app], work, reject="doesn't like bad as input")
    for dialect in ("c89", "c99"):
        emit(dialect)
        host(dialect)
        run([exe], work, reject="expected a compact integer" if dialect == "c89" else "doesn't like bad as input")
    run([build / "logoc", "--target", "js", app, "-o", module], work)
    run(run_js, work, reject="doesn't like bad as input")
    for args in ("2", "2 8 4"):
        app.write_text(f"print (clceildiv {args})\n")
        for dialect in ("c89", "c99", "js"):
            emit(dialect, reject="expects two inputs")


def browser(options, work, with_crc):
    work.mkdir()
    consumer = work / "source"
    run(["git", "clone", "--quiet", "--no-hardlinks", options.logo, consumer], work)
    inputs = ("bindings/logo/ceildiv-interpreter.c", "bindings/logo/ceildiv-number.h",
              "c/core/ceildiv.c", "include/crisp/ceildiv.h")
    staged = {name: name for name in inputs}
    features = ["--with-crisplib-ceildiv"]
    if with_crc:
        features.append("--with-crisplib-crc16")
        staged.update({"interpreter.c": "bindings/logo/interpreter.c", "parts.h": "bindings/logo/parts.h",
                       "crc16.c": "c/core/crc16.c", "include/crisp/crc16.h": "include/crisp/crc16.h",
                       "include/crisp/types.h": "include/crisp/types.h"})
    for path, source in {**staged, "LICENSE": "LICENSE"}.items():
        dest = consumer / "core/crisplib" / path
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(ROOT / source, dest)
    runtime, archive, public = (work / name for name in ("runtime", "worker.tgz", "public"))
    run(["python3", "scripts/build_wasm.py", *features, "--emcc", options.emcc,
         "--work-dir", work / "link", "--output", runtime], consumer)
    receipt = json.loads((runtime / "build.json").read_text())
    hashes = {item["path"]: item["sha256"] for item in receipt["inputs"]}
    for path, source in staged.items():
        if hashes.get("core/crisplib/" + path) != hashlib.sha256((ROOT / source).read_bytes()).hexdigest():
            raise RuntimeError(f"wrong SDK input in browser package: {path}")
    run(["python3", "scripts/package_browser.py", "build", "--runtime", runtime, "--output", archive], consumer)
    run(["python3", "scripts/package_browser.py", "verify", archive], consumer)
    with tarfile.open(archive) as package:
        package.extractall(public / "logo", filter="data")
    if (ROOT / "LICENSE").read_bytes() != (public / "logo/licenses/CRISPLIB-LICENSE.txt").read_bytes():
        raise RuntimeError("missing CrispLib MIT notice")
    cases = [("logo", source, values, False) for _, source, values in programs()]
    cases.extend([("logo", rich_inputs, [-1] * 4, False), ("logo", bad_input, [], True)])
    cases.append(("logo", composition[1], composition[2], False))
    if with_crc:
        cases = [("logo", checksum[1], checksum[2], False)]
    runpy.run_path(str(ROOT / "tools/test-basic-logo-browser.py"))["run_workers"](public, cases, options.chromium)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--logo", required=True, type=Path)
    parser.add_argument("--cc", default=os.environ.get("CC", "cc"))
    for name in ("ack-sdk", "ack-boot", "i386-runner", "cpm-runner", "emcc", "chromium"):
        parser.add_argument("--" + name, type=lambda path: Path(path).resolve())
    parser.add_argument("--browser", action="store_true")
    options = parser.parse_args()
    options.logo = options.logo.resolve()
    if options.browser and not options.emcc:
        parser.error("--browser requires --emcc")
    if options.cpm_runner and not options.ack_boot:
        parser.error("--cpm-runner requires --ack-boot")
    if (options.i386_runner or options.cpm_runner) and not options.ack_sdk:
        parser.error("target runners require --ack-sdk")
    with tempfile.TemporaryDirectory(prefix="ceildiv-logo-") as tmp:
        work = Path(tmp)
        native(options, work)
        if options.browser:
            browser(options, work / "browser", False)
            browser(options, work / "with-crc", True)
        success("crisp.ceildiv", "crisplogo", core, fixture, __file__)


if __name__ == "__main__":
    main()
