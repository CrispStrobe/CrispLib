#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Replay Gregorian month lengths through an installed CrispBASIC frontend."""
import argparse
import csv
import os
from pathlib import Path
import runpy
import shutil
import tempfile

from calendar_vectors import date_cases
from catalog_evidence import success

shared = runpy.run_path(str(Path(__file__).with_name("test-basic-logo.py")))
SDK, run, check, includes = (shared[k] for k in ("SDK", "run", "check", "INCLUDES"))
fixture = SDK / "tests/calendar-basic/check.bas"
core = SDK / "c/core/calendar.c"


def programs():
    yield "example", fixture.read_text(), [28, 29, 31, 31, 0, 0, 1, 0]
    with (SDK / "tests/vectors/calendar.tsv").open() as stream:
        rows = list(csv.DictReader(stream, delimiter="\t"))
    for start in range(0, len(rows), 8):
        group = rows[start:start + 8]
        lines = [f"{10 * i} PRINT ;FNcldaysinmonth({r['year']},{r['month']})"
                 for i, r in enumerate(group, 1)]
        yield f"vectors-{start//8+1}", "\n".join([*lines, "900 END", ""]), [int(r["days"]) for r in group]
    dates = date_cases()
    for start in range(0, len(dates), 8):
        group = dates[start:start + 8]
        lines = [f"{10 * i} PRINT ;FNcldatevalid({year},{month},{day})"
                 for i, (year, month, day, _) in enumerate(group, 1)]
        yield f"date-{start}", "\n".join([*lines, "900 END", ""]), [row[3] for row in group]
    yield "rich", ("10 PRINT ;FNcldaysinmonth(2024.5,2):PRINT ;FNcldaysinmonth(2024,2.5)\n"
                   "20 PRINT ;FNcldaysinmonth(67560,2):PRINT ;FNcldaysinmonth(2024,65538)\n"
                   "30 PRINT ;FNcldatevalid(2000,2,29.5):PRINT ;FNcldatevalid(2000,2,65565)\n40 END\n"), [0]*6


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
        raise RuntimeError("Calendar release license differs from the supplier")
    cases = [("basic", source, expected, False) for _, source, expected in programs()]
    cases.append(("basic", '10 ON ERROR PRINT ;ERR:END\n20 PRINT ;FNcldaysinmonth(0,"bad")\n', [6], False))
    cases.append(("basic", '10 ON ERROR PRINT ;ERR:END\n20 PRINT ;FNcldatevalid(0,2,"bad")\n', [6], False))
    worker = runpy.run_path(str(Path(__file__).with_name("test-basic-logo-browser.py")))
    worker["run_workers"](public, cases, opts.chromium)


def replay(opts, work):
    app, generated, exe = work / "check.bas", work / "check.c", work / "check"
    cli = ["node", opts.basic / "bin/crispbasic.mjs", "compile", app, "--emit-c", "-o", generated]
    def emit(compact=False, target="native", additional_flags=()):
        flags = ["--numeric-profile", "portable-integer"] if compact else []
        run([*cli, "--allow-crisplib-calendar", "--target", target, *flags, *additional_flags], work)
    if opts.basic_native:
        shim = work / "calendar.so"
        flags = ["-DCL_BBCSDL_CLANG_DISPATCH"] if opts.clang_dispatch else []
        run([opts.cc, "-std=c99", "-shared", "-fPIC", *flags, *includes,
             SDK / "bindings/basic/calendar-interpreter.c", core, "-o", shim], work)
        definition = (SDK / "bindings/basic/calendar-interpreter.bas").read_text()
    ack = opts.ack_sdk
    if opts.cpm_runner:
        setup = runpy.run_path(str(Path(__file__).with_name("test-search-basic-logo.py")))
        cpm = setup["cpm_model"](ack, opts.ack_boot, work)
    for name, source, expected in programs():
        if opts.basic_native:
            app.write_text(source + definition)
            check(name + " BBCSDL", [opts.basic_native, app], expected, work,
                  env=dict(os.environ, LD_PRELOAD=str(shim)))
        app.write_text(source)
        for compact in ([False] if name == "rich" else [False, True]):
            emit(compact)
            dialect = "c89" if compact else "c99"
            cc = [opts.cc, "-std=" + dialect, "-pedantic-errors", *includes, generated]
            if name == "example":
                run([*cc, "-lm", "-o", exe], work, reject="cl_calendar_days")
            run([*cc, core, "-lm", "-o", exe], work)
            check(name + " " + dialect, [exe], expected, work)
        if opts.emcc:
            emit(target="wasm32-wasi")
            wasm = work / "app.wasm"
            run([opts.emcc, "-O2", "-sSTANDALONE_WASM=1", "-sSUPPORT_LONGJMP=wasm",
                 *includes, generated, core, "-lm", "-o", wasm], work)
            check(name + " WASI", ["node", "--no-warnings", SDK / "tests/basic/run-wasi.mjs", wasm], expected, work)
        if ack and name != "rich":
            models = [(m, m, ack / "lib/ack/em_int") for m in ("em22", "em44")]
            if opts.i386_runner:
                models.append(("linux386", "native", opts.i386_runner))
            if opts.cpm_runner:
                models.append((cpm, "cpm8080", opts.cpm_runner))
            for model, target, runner in models:
                emit(True, target)
                image = work / ("check.com" if target == "cpm8080" else "check.out")
                run([ack / "bin/ack", "-m" + model, "-.c", *includes, "-o", image, generated, core],
                    work, env=dict(os.environ, ACKDIR=str(ack)))
                check(name + " " + model, [runner, image], expected, work)
    # A PRNG-derived month feeds the calendar; the length seeds the next draw.
    app.write_text("10 m%=1+(FNclprngnext(1) MOD 12)\n"
                   "20 d%=FNcldaysinmonth(2024,m%):PRINT ;d%\n"
                   "30 PRINT ;FNclprngnext(d% * FNcldatevalid(2024,m%,d%)):END\n")
    for compact in (False, True):
        emit(compact, additional_flags=["--allow-crisplib-prng"])
        dialect = "c89" if compact else "c99"
        run([opts.cc, "-std=" + dialect, "-pedantic-errors", *includes,
             generated, core, SDK / "c/core/prng.c", "-lm", "-o", exe], work)
        check("calendar and PRNG " + dialect, [exe], [30, 5130], work)
    for expression in ('FNcldaysinmonth(0,"bad")', 'FNcldatevalid(0,2,"bad")'):
        app.write_text(f'10 PRINT ;{expression}\n20 END\n')
        emit()
        run([opts.cc, "-std=c99", *includes, generated, core, "-lm", "-o", exe], work)
        run([exe], work, reject="type mismatch")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--basic", required=True, type=lambda p: Path(p).resolve())
    for key in ("basic-native", "basic-wasm", "chromium", "emcc", "ack-sdk", "i386-runner", "cpm-runner", "ack-boot"):
        parser.add_argument("--" + key, type=lambda p: Path(p).resolve())
    parser.add_argument("--cc", default=os.environ.get("CC", "clang"))
    parser.add_argument("--clang-dispatch", action="store_true")
    opts = parser.parse_args()
    if opts.cpm_runner and not (opts.ack_sdk and opts.ack_boot):
        parser.error("--cpm-runner needs --ack-sdk and --ack-boot")
    with tempfile.TemporaryDirectory(prefix="calendar-basic-") as tmp:
        work = Path(tmp)
        replay(opts, work)
        if opts.basic_wasm:
            browser(opts, work)
        success("crisp.calendar", "crispbasic", core, fixture, __file__)

if __name__ == "__main__":
    main()
