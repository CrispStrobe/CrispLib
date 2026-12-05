#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Execute the bounded sort through CrispBASIC and CrispLogo runtimes."""
import argparse
import csv
import hashlib
import json
import os
from pathlib import Path
import runpy
import shutil
import tempfile

from catalog_evidence import success

shared = runpy.run_path(str(Path(__file__).with_name("test-search-basic-logo.py")))
SDK, run, check = (shared[name] for name in ("SDK", "run", "check"))
CORE = SDK / "c/core/sort.c"
INCLUDES = [f"-I{SDK}", f"-I{SDK / 'include'}"]
FIXTURES = {"basic": SDK / "tests/sort-basic/range.bas", "logo": SDK / "tests/sort-logo/range.lgo"}


def vectors():
    def values(text):
        return [int(x) for x in text.split(",") if x]
    with (SDK / "tests/vectors/sort.tsv").open() as stream:
        return [(values(row["values"]), int(row["first"]), int(row["limit"]), values(row["expected"]))
                for row in csv.DictReader(stream, delimiter="\t")]


def basic_program(rows):
    capacity = max(len(data) for data, _, _, _ in rows)
    lines = [f"DIM cldata%({max(0, capacity-1)})"]
    expected = []
    for data, first, limit, result in rows:
        lines.extend(f"cldata%({i})={value}" for i, value in enumerate(data))
        lines.extend([f"cln%={len(data)}:clfirst%={first}:cllimit%={limit}:GOSUB 62000", "PRINT ;clstatus%"])
        if data:
            lines.append("FOR k%=0 TO cln%-1:PRINT ;cldata%(k%):NEXT")
        expected.extend([0, *result])
    lines.append("END")
    return "".join(f"{i*10} {line}\n" for i, line in enumerate(lines, 1)), expected


def logo_program(rows):
    capacity = max(len(data) for data, _, _, _ in rows)
    lines = ["to clsortread :i"]
    for i in range(capacity):
        lines.append(f'  if :i = {i} [make "clhigh :h{i} make "cllow :l{i} stop]')
    lines.extend(['  print "invalid.read', "end", "to clsortwrite :i :h :l"])
    for i in range(capacity):
        lines.append(f'  if :i = {i} [make "h{i} :h make "l{i} :l stop]')
    lines.extend(['  print "invalid.write', "end"])
    expected = []
    for row, (data, first, limit, result) in enumerate(rows):
        lines.append(f"to vector{row}")
        # Dynamic scope lets both accessors reach these distinct caller slots.
        for i, value in enumerate(data):
            lines.extend([f'  localmake "h{i} {value // 256}', f'  localmake "l{i} {value % 256}'])
        lines.extend([f"  clsort {len(data)} {first} {limit}", "  print :clstatus"])
        for i in range(len(data)):
            lines.extend([f"  print :h{i}", f"  print :l{i}"])
        lines.append("end")
        expected.append(0)
        for value in result:
            expected.extend(divmod(value, 256))
    lines.extend(f"vector{i}" for i in range(len(rows)))
    return "\n".join(lines) + "\n", expected


def programs(language, combined=False):
    basic = language == "basic"
    if combined:
        fixture = FIXTURES[language].with_name("combined" + FIXTURES[language].suffix)
        expected = [0, -32768, 32767, 0, 1, 10673] if basic else [0, -128, 0, 127, 255, 0, 1, 41, 177]
        yield "combined", fixture.read_text(), expected
        return
    example = [0, 8, -32768, 7, -2, 1, 40000, 1, 1, 1, 1, -2] if basic else [0, -128, 0, 127, 255, 1, 128, 1, 1, 1, 1, 127]
    yield "example", FIXTURES[language].read_text(), example
    rows = vectors()
    # Bound each generated application separately for the 64 KiB retro guest.
    for i in range(0, len(rows), 3):
        caller, expected = (basic_program if basic else logo_program)(rows[i:i + 3])
        yield f"vectors{i//3+1}", caller, expected
    if not basic:
        caller = (SDK / "bindings/logo/sort-list.lgo").read_text() + (SDK / "tests/sort-logo/list.lgo").read_text()
        yield "list", caller, [0, "[1 0] [-128 0] [0 254] [1 255]", "[1 0] [0 254] [-128 0] [1 255]",
                               1, "[0 2] [0 1] [0 256]", 1, 1]


def source(language, caller, provider, combined=False):
    base = SDK / "bindings" / language
    if language == "basic":
        for name in (("sort", "search") if combined else ("sort",)):
            caller += (base / f"{name}.bas").read_text() + (base / f"{name}-{provider}.bas").read_text()
        if combined and provider != "compiled":
            # CRC is a BASIC FN on interpreted routes. Reserve lines above the numbered subroutines.
            fn = (base / f"{provider}.bas").read_text()
            caller += "".join(f"{65000 + i * 10} {line}\n" for i, line in enumerate(fn.splitlines()))
        return caller
    if combined:
        caller = (base / "search.lgo").read_text() + caller
    return (base / "sort.lgo").read_text() + caller


def qualify(language, tree, opts, work):
    folder = work / language
    folder.mkdir()
    basic = language == "basic"
    app = folder / FIXTURES[language].name
    generated, binary = folder / "program.c", folder / "app"
    cpm = shared["cpm_model"](opts.ack_sdk, opts.ack_boot, folder) if opts.cpm_runner else None
    modules = ("sort", "search", "crc16") if opts.combined else ("sort",)
    cores = [SDK / f"c/core/{name}.c" for name in modules]
    if basic:
        if opts.basic_native:
            shim = folder / "shim.so"
            flags = ["-DCL_BBCSDL_CLANG_DISPATCH"] if opts.clang_dispatch else []
            run([opts.cc, "-std=c99", "-fPIC", "-shared", *flags, *INCLUDES,
                 *[SDK / "bindings/basic" / ("interpreter.c" if name == "crc16" else f"{name}-interpreter.c")
                   for name in modules], *cores, "-o", shim], folder)
    else:
        build = folder / "build"
        roots = ["CRISPLIB_SORT_ROOT"]
        if opts.combined:
            roots.extend(["CRISPLIB_ROOT", "CRISPLIB_SEARCH_ROOT"])
        run(["cmake", "-S", tree, "-B", build, "-DBUILD_FOR_HOST=ON",
             f"-DCMAKE_C_COMPILER={opts.cc}", *[f"-D{name}={SDK}" for name in roots]], folder)
        run(["cmake", "--build", build, "--target", "logo", "logoc", "--parallel", "4"], folder)

    def emit(dialect, target="native", *, refuse=False):
        if basic:
            flags = ["--numeric-profile", "portable-integer"] if dialect == "c89" else []
            if not refuse:
                flags.extend("--allow-crisplib-" + name for name in modules)
            run(["node", tree / "bin/crispbasic.mjs", "compile", app, "--target", target,
                 *flags, "--emit-c", "-o", generated], folder, reject="undefined FNclsortafter" if refuse else None)
        else:
            run([build / "logoc", "--target", dialect, app, "-o", generated], folder)

    for corpus, caller, expected in programs(language, opts.combined):
        label = f"{language} sort {corpus}"
        if basic and opts.basic_native:
            app.write_text(source(language, caller, "interpreter", opts.combined))
            check(label + " BBCSDL", [opts.basic_native, app], expected, folder,
                  env=dict(os.environ, LD_PRELOAD=str(shim)))
        app.write_text(source(language, caller, "compiled", opts.combined))
        if not basic:
            check(label + " interpreter", [build / "logo", app], expected, folder)
        elif corpus == "example":
            emit("c99", refuse=True)
        for dialect in (("c99",) if corpus == "list" else ("c89", "c99")):
            emit(dialect)
            cc = [opts.cc, "-std=" + dialect, "-pedantic-errors", *INCLUDES, generated]
            if corpus == "example":
                run([*cc, "-lm", "-o", binary], folder, reject="cl_sort_i16_after")
            run([*cc, *cores, "-lm", "-o", binary], folder)
            check(label + " host " + dialect, [binary], expected, folder)
        if opts.emcc:
            emit("c99", "wasm32-wasi")
            wasm = folder / "app.wasm"
            run([opts.emcc, "-std=c99", "-O2", "-sSTANDALONE_WASM=1", "-sSUPPORT_LONGJMP=wasm",
                 "-sALLOW_MEMORY_GROWTH=0", "-sINITIAL_MEMORY=2097152", "-sSTACK_SIZE=262144",
                 *INCLUDES, generated, *cores, "-lm", "-o", wasm], folder)
            check(label + " Node/WASI", ["node", "--no-warnings", SDK / "tests/basic/run-wasi.mjs", wasm],
                  expected, folder)
        if opts.ack_sdk and corpus != "list":
            ack = opts.ack_sdk
            for model, target, runner in [
                ("em22", "em22", ack / "lib/ack/em_int"), ("em44", "em44", ack / "lib/ack/em_int"),
                ("linux386", "native", opts.i386_runner), (cpm, "cpm8080", opts.cpm_runner),
            ]:
                if not runner:
                    continue
                emit("c89", target)
                image = folder / ("app.com" if model == cpm else "app.out")
                run([ack / "bin/ack", "-m" + model, "-.c", *INCLUDES, "-o", image, generated, *cores],
                    folder, env=dict(os.environ, ACKDIR=str(ack)))
                check(label + " ACK " + model, [runner, image], expected, folder)
    if not opts.combined:
        success("crisp.sort", "crisp" + language, CORE, FIXTURES[language], __file__)


def browser(trees, opts, work):
    runner = runpy.run_path(str(Path(__file__).with_name("test-basic-logo-browser.py")))
    public = work / "public"
    if "basic" in trees:
        shutil.copytree(trees["basic"] / "src", public / "basic/src")
        dest = public / "basic/.build/wasm"
        dest.mkdir(parents=True)
        for name in ("crispbasic.mjs", "crispbasic.wasm"):
            shutil.copyfile(opts.basic_wasm / name, dest / name)
    if "logo" in trees:
        tree = trees["logo"]
        web = public / "logo"
        shutil.copytree(tree / "web", web)
        inputs = {"sort.c": CORE}
        for name in ("sort.h", "search.h", "types.h"):
            inputs["include/crisp/" + name] = SDK / "include/crisp" / name
        for name in ("sort-interpreter.c", "sort-arguments.h", "search-number.h"):
            inputs[name] = SDK / "bindings/logo" / name
        flags = ["--with-crisplib-sort"]
        if opts.combined:
            flags.extend(["--with-crisplib-search", "--with-crisplib-crc16"])
            for name in ("search", "crc16"):
                inputs[name + ".c"] = SDK / f"c/core/{name}.c"
            inputs["include/crisp/crc16.h"] = SDK / "include/crisp/crc16.h"
            for name in ("interpreter.c", "parts.h", "search-interpreter.c", "search-arguments.h"):
                inputs[name] = SDK / "bindings/logo" / name
        for name, supplier in inputs.items():
            target = tree / "core/crisplib" / name
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(supplier, target)
        run(["python3", "scripts/build_wasm.py", *flags, "--emcc", opts.emcc,
             "--work-dir", work / "link", "--output", web / "runtime"], tree)
        receipt = json.loads((web / "runtime/build.json").read_text())
        digests = {item["path"]: item["sha256"] for item in receipt["inputs"]}
        for name, supplier in inputs.items():
            if digests.get("core/crisplib/" + name) != hashlib.sha256(supplier.read_bytes()).hexdigest():
                raise RuntimeError("missing or incorrect browser runtime source: " + name)
    cases = [(language, source(language, caller, "standalone", opts.combined), expected, False)
             for language in trees for _, caller, expected in programs(language, opts.combined)]
    runner["run_workers"](public, cases, opts.chromium)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for option in ("basic", "logo", "basic-native", "ack-sdk", "i386-runner", "cpm-runner",
                   "emcc", "basic-wasm", "chromium", "ack-boot"):
        parser.add_argument("--" + option, type=lambda path: Path(path).resolve())
    parser.add_argument("--cc", default=os.environ.get("CC", "clang"))
    parser.add_argument("--clang-dispatch", action="store_true")
    parser.add_argument("--browser", action="store_true")
    parser.add_argument("--combined", action="store_true",
                        help="run one application using CRC, search and sort with all three enabled")
    opts = parser.parse_args()
    if not (opts.basic or opts.logo):
        parser.error("supply --basic or --logo")
    if opts.browser and ((opts.basic and not opts.basic_wasm) or (opts.logo and not opts.emcc)):
        parser.error("browser BASIC needs --basic-wasm and browser Logo needs --emcc")
    if opts.cpm_runner and not opts.ack_boot:
        parser.error("--cpm-runner requires --ack-boot")
    if (opts.i386_runner or opts.cpm_runner) and not opts.ack_sdk:
        parser.error("native ACK replay requires --ack-sdk")
    with tempfile.TemporaryDirectory(prefix="crisplib-sort-") as temporary:
        work = Path(temporary)
        trees = {}
        for name, path in (("basic", opts.basic), ("logo", opts.logo)):
            if path:
                tree = shared["checkout"](name, path, work)
                run(["git", "apply", SDK / "bindings" / name / "sort-frontend.patch"], tree)
                trees[name] = tree
        if opts.browser:
            browser(trees, opts, work)
        else:
            for language, tree in trees.items():
                qualify(language, tree, opts, work)


if __name__ == "__main__":
    main()
