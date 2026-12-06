#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Replay Gregorian month lengths with an installed calendar-enabled CrispLogo frontend."""
import argparse
import csv
import hashlib
import json
import os
from pathlib import Path
import runpy
import shutil
import tarfile
import tempfile

from calendar_vectors import date_cases
from catalog_evidence import success

shared = runpy.run_path(str(Path(__file__).with_name("test-basic-logo.py")))
SDK, run, check, INCLUDES = (shared[k] for k in ("SDK", "run", "check", "INCLUDES"))
FIXTURE = SDK / "tests/calendar-logo/check.lgo"
CORE = SDK / "c/core/calendar.c"


def programs():
    yield "fixture", FIXTURE.read_text(), [28, 29, 28, 29, 31, 31, 30, 0, 0, 0, 0, 0, 1, 0]
    with (SDK / "tests/vectors/calendar.tsv").open() as f:
        rows = list(csv.DictReader(f, delimiter="\t"))

    def number(s):
        value = int(s)
        return str(value) if value >= 0 else f"(0 - {-value})"

    # The compact frontend bounds the number of nodes in each compilation unit.
    for offset in range(0, len(rows), 12):
        chunk = rows[offset:offset + 12]
        source = "".join(f'print crispdaysinmonth {number(row["year"])} {number(row["month"])}\n'
                         for row in chunk)
        yield f"vectors-{offset}", source, [int(row["days"]) for row in chunk]

    dates = date_cases()
    for offset in range(0, len(dates), 8):
        chunk = dates[offset:offset + 8]
        source = "".join(f"print crispdatevalid {number(y)} {number(m)} {number(d)}\n" for y, m, d, _ in chunk)
        yield f"date-{offset}", source, [row[3] for row in chunk]


def execute(opts, work):
    build = work / "native"
    run(["cmake", "-S", opts.logo, "-B", build, "-DBUILD_FOR_HOST=ON",
         f"-DCRISPLIB_CALENDAR_ROOT={SDK}", f"-DCRISPLIB_ROOT={SDK}", f"-DCMAKE_C_COMPILER={opts.cc}"], work)
    run(["cmake", "--build", build, "--target", "logo", "logoc", "--parallel", "3"], work)
    app, generated, exe = (work / name for name in ("check.lgo", "check.c", "check"))
    def emit(dialect):
        run([build / "logoc", "--target", dialect, app, "-o", generated], work)

    models = []
    if opts.ack_sdk:
        em = opts.ack_sdk / "lib/ack/em_int"
        models.extend((model, em) for model in ("em22", "em44"))
        if opts.i386_runner:
            models.append(("linux386", opts.i386_runner))
        if opts.cpm_runner:
            cpm_model = runpy.run_path(str(SDK / "tools/test-search-basic-logo.py"))["cpm_model"]
            models.append((cpm_model(opts.ack_sdk, opts.ack_boot, work), opts.cpm_runner))

    # Feed the leap day count as a byte to the shipped CRC-16/CCITT-FALSE reporter.
    composition = ('calendar-crc16', 'make "days crispdaysinmonth 2000 2\n'
                   'print clcrc16hi 255 255 :days\nprint clcrc16lo 255 255 :days\n', [34, 108])
    valid_crc = ('date-crc16', 'make "valid crispdatevalid 2000 2 29\n'
                 'print clcrc16hi 255 255 :valid\nprint clcrc16lo 255 255 :valid\n', [241, 209])
    for name, source, expected in (*programs(), composition, valid_crc):
        providers = [CORE, SDK / "c/core/crc16.c"] if name in ("calendar-crc16", "date-crc16") else [CORE]
        app.write_text(source)
        check(name + " interpreter", [build / "logo", app], expected, work)
        for dialect in ("c99", "c89"):
            emit(dialect)
            cmd = [opts.cc, "-std=" + dialect, "-pedantic-errors", *INCLUDES, generated]
            if name == "fixture":
                run([*cmd, "-lm", "-o", exe], work, reject="cl_calendar_days")
            run([*cmd, *providers, "-lm", "-o", exe], work)
            check(name + " host " + dialect, [exe], expected, work)
            if dialect == "c99" and opts.emcc:
                wasm = work / "app.wasm"
                run([opts.emcc, "-std=c99", "-O2", "-sSTANDALONE_WASM=1", "-sSUPPORT_LONGJMP=wasm",
                     "-sALLOW_MEMORY_GROWTH=0", "-sINITIAL_MEMORY=2097152", "-sSTACK_SIZE=262144",
                     *INCLUDES, generated, *providers, "-lm", "-o", wasm], work)
                check(name + " compiled Wasm", ["node", "--no-warnings", SDK / "tests/basic/run-wasi.mjs", wasm],
                      expected, work)
            if dialect == "c89" and opts.ack_sdk:
                for model, runner in models:
                    image = work / ("app.com" if model.startswith("cpm") else "app.out")
                    run([opts.ack_sdk / "bin/ack", "-m" + model, "-.c", *INCLUDES, "-o", image, generated, *providers],
                        work, env=dict(os.environ, ACKDIR=str(opts.ack_sdk)))
                    check(name + " " + model, [runner, image], expected, work)

    app.write_text("print crispdaysinmonth 2024 2.5\nprint crispdaysinmonth 67560 2\n"
                   "print crispdatevalid 2000 2 29.5\nprint crispdatevalid 2000 2 65565\n")
    check("out-of-domain and fractional inputs", [build / "logo", app], [0]*4, work)
    emit("c99")
    run([opts.cc, "-std=c99", *INCLUDES, generated, CORE, "-lm", "-o", exe], work)
    check("rich numeric bounds", [exe], [0]*4, work)
    run([build / "logoc", "--target", "c89", app, "-o", generated], work, reject="exact integer")
    for expression, wrong_arity, diagnostic in (
        ('crispdaysinmonth "bad 2', '(crispdaysinmonth 2024 2 1)', 'expects two inputs'),
        ('crispdatevalid 0 2 "bad', '(crispdatevalid 2000 2)', 'expects three inputs'),
    ):
        app.write_text(f"print {expression}\n")
        run([build / "logo", app], work, reject="bad")
        for dialect in ("c99", "c89"):
            app.write_text(f"print {expression}\n")
            emit(dialect)
            run([opts.cc, "-std=" + dialect, *INCLUDES, generated, CORE, "-lm", "-o", exe], work)
            run([exe], work, reject="expected a compact integer" if dialect == "c89" else "bad")
            app.write_text(f"print {wrong_arity}\n")
            run([build / "logoc", "--target", dialect, app, "-o", generated], work, reject=diagnostic)


def browser(opts, work):
    # Stage into a private checkout so parallel qualifications can share the source.
    tree = work / "consumer"
    run(["git", "clone", "--quiet", "--local", opts.logo, tree], work)
    inputs = ("bindings/logo/calendar-interpreter.c", "bindings/logo/calendar-number.h",
              "c/core/calendar.c", "include/crisp/types.h", "include/crisp/calendar.h")
    for name in (*inputs, "LICENSE"):
        path = tree / "core/crisplib" / name
        path.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(SDK / name, path)
    runtime, package = work / "runtime", work / "logo.tar.gz"
    run(["python3", "scripts/build_wasm.py", "--with-crisplib-calendar", "--emcc", opts.emcc,
         "--work-dir", work / "link", "--output", runtime], tree)
    receipt = json.loads((runtime / "build.json").read_text())
    hashes = {i["path"]: i["sha256"] for i in receipt["inputs"]}
    for name in inputs:
        if hashes.get("core/crisplib/" + name) != hashlib.sha256((SDK / name).read_bytes()).hexdigest():
            raise RuntimeError("browser source mismatch: " + name)
    run(["python3", "scripts/package_browser.py", "build", "--runtime", runtime, "--output", package], tree)
    run(["python3", "scripts/package_browser.py", "verify", package], tree)
    public = work / "public"
    with tarfile.open(package) as archive:
        archive.extractall(public / "logo", filter="data")
    if (SDK / "LICENSE").read_bytes() not in (public / "logo/README.md").read_bytes():
        raise RuntimeError("calendar package is missing the CrispLib license")
    cases = [("logo", source, expected, False) for _, source, expected in programs()]
    cases.append(("logo", 'print crispdaysinmonth "bad 2\n', [], True))
    cases.append(("logo", 'print crispdatevalid 0 2 "bad\n', [], True))
    runpy.run_path(str(SDK / "tools/test-basic-logo-browser.py"))["run_workers"](public, cases, opts.chromium)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--logo", type=Path, required=True)
    parser.add_argument("--cc", default=os.environ.get("CC", "cc"))
    for option in ("emcc", "ack-sdk", "i386-runner", "cpm-runner", "ack-boot", "chromium"):
        parser.add_argument("--" + option, type=lambda s: Path(s).resolve())
    parser.add_argument("--browser", action="store_true")
    opts = parser.parse_args()
    opts.logo = opts.logo.resolve()
    if opts.browser and not opts.emcc:
        parser.error("--browser requires --emcc (pinned Emscripten 4.0.23)")
    if opts.cpm_runner and not (opts.ack_sdk and opts.ack_boot):
        parser.error("--cpm-runner requires --ack-sdk and --ack-boot")
    if opts.i386_runner and not opts.ack_sdk:
        parser.error("--i386-runner requires --ack-sdk")
    with tempfile.TemporaryDirectory(prefix="calendar-logo-") as temporary:
        work = Path(temporary)
        execute(opts, work)
        if opts.browser:
            browser(opts, work)
        success("crisp.calendar", "crisplogo", CORE, FIXTURE, __file__)


if __name__ == "__main__":
    main()
