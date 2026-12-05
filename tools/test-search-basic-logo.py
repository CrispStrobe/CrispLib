#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Replay the indexed i16 search from BASIC and Logo on real consumer runtimes."""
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

shared = runpy.run_path(str(Path(__file__).with_name("test-basic-logo.py")))
SDK, run, check = (shared[name] for name in ("SDK", "run", "check"))
CORE = SDK / "c/core/search.c"
INCLUDES = [f"-I{SDK}", f"-I{SDK / 'include'}"]
FIXTURES = {language: SDK / f"tests/search-{language}/lower-bound.{extension}"
            for language, extension in (("basic", "bas"), ("logo", "lgo"))}
EXAMPLE = [(0, 1), (1, 1), (4, 0), (5, 1), (0, 0), (5, 0), (-1, 0), (-1, 0), (-1, 0)]


def vectors():
    with (SDK / "tests/vectors/search.tsv").open() as stream:
        return [([int(x) for x in row["values"].split(",") if x], int(row["key"]),
                 (int(row["position"]), int(row["found"])))
                for row in csv.DictReader(stream, delimiter="\t")]


def data_program(language, rows):
    capacity = max(len(data) for data, _, _ in rows)
    if language == "basic":
        lines = [f"DIM cldata%({max(0, capacity-1)})"]
        for data, key, _ in rows:
            lines.extend(f"cldata%({i})={value}" for i, value in enumerate(data))
            lines.extend([f"cln%={len(data)}:clkey%={key}", "GOSUB 64000",
                          'PRINT ;clindex%;",";clfound%'])
        lines.append("END")
        return "".join(f"{i*10} {line}\n" for i, line in enumerate(lines, 1))
    lines = ["to clsearchread :index"]
    for i in range(capacity):
        lines.append(f'  if :index = {i} [make "clsamplehi :h{i} make "clsamplelo :l{i} stop]')
    lines.extend(['  print "unexpected.index', "end"])
    for j, (data, key, _) in enumerate(rows):
        lines.append(f"to row{j}")
        for i, value in enumerate(data):
            lines.extend([f'  make "h{i} {value // 256}', f'  make "l{i} {value % 256}'])
        lines.extend([f"  cllowerbound {len(data)} {capacity} {key // 256} {key % 256}",
                      "  print :clindex", "  print :clfound", "end"])
    lines.extend(f"row{j}" for j in range(len(rows)))
    return "\n".join(lines) + "\n"


def programs(language):
    rows = vectors()
    result = [("example", FIXTURES[language].read_text(), EXAMPLE),
              ("vectors", data_program(language, rows), [entry[2] for entry in rows])]
    tests = FIXTURES[language].parent
    if language == "basic":
        result.append(("capacity", (tests / "capacity.bas").read_text(), [(-1, 0)] * 4 + [(0, 0)]))
    else:
        list_reader = (SDK / "bindings/logo/search-list.lgo").read_text()
        result.extend([
            ("capacity", (tests / "capacity.lgo").read_text(), [(32767, 0), (0, 1), (-1, 0)]),
            ("list", list_reader + (tests / "list.lgo").read_text(), [(1, 1), (0, 0)] + [(-1, 0)] * 7),
        ])
    return result


def source(language, caller, provider):
    bindings = SDK / "bindings" / language
    if language == "basic":
        return caller + (bindings / "search.bas").read_text() + (bindings / f"search-{provider}.bas").read_text()
    return (bindings / "search.lgo").read_text() + caller


def output(language, pairs):
    if language == "basic":
        return [f"{position},{found}" for position, found in pairs]
    return [value for pair in pairs for value in pair]


def checkout(language, local, work):
    tree = shared["checkout"](language, local, work)
    bindings = SDK / "bindings" / language
    if language == "logo":
        run(["git", "apply", bindings / "browser.patch"], tree)
    run(["git", "apply", bindings / "search-frontend.patch"], tree)
    return tree


def cpm_model(ack, startup, folder):
    # ACK's CP/M startup reserves only 512 bytes for all generated C frames.
    # Keep its startup and link order; select a 4 KiB stack for this program.
    original = startup.read_bytes()
    if hashlib.sha256(original).hexdigest() != "0da23993c34b526d7f9877652b0d30520f7cffc20ad0d7e98b97b12d89398178":
        raise ValueError("incorrect CP/M startup: expected ACK 734ac299")
    (folder / "boot.s").write_bytes(original.replace(b"STACKSIZE = 512", b"STACKSIZE = 4096"))
    run([ack / "bin/ack", "-mcpm", "-DUSE_I80_RSTS", "-c.o", "boot.s"],
        folder, env=dict(os.environ, ACKDIR=str(ack)))
    descriptor = (ack / "share/ack/descr/cpm").read_bytes()
    if descriptor.count(b"{PLATFORMDIR}/boot.o") != 1:
        raise ValueError("unexpected CP/M descriptor")
    (folder / "cpm-search").write_bytes(descriptor.replace(b"{PLATFORMDIR}/boot.o", b"boot.o"))
    return "cpm-search"


def qualify(language, tree, opts, work):
    folder = work / language
    folder.mkdir()
    app = folder / FIXTURES[language].name
    generated, binary = folder / "program.c", folder / "app"
    basic = language == "basic"
    cpm = cpm_model(opts.ack_sdk, opts.ack_boot, folder) if opts.cpm_runner else None
    if basic:
        cli = ["node", tree / "bin/crispbasic.mjs", "compile", app]
        if opts.basic_native:
            shim = folder / "shim.so"
            compiler_args = ["-DCL_BBCSDL_CLANG_DISPATCH"] if opts.clang_dispatch else []
            run([opts.cc, "-std=c99", "-fPIC", "-shared", *compiler_args, *INCLUDES,
                 SDK / "bindings/basic/search-interpreter.c", CORE, "-o", shim], folder)
    else:
        build = folder / "build"
        run(["cmake", "-S", tree, "-B", build, "-DBUILD_FOR_HOST=ON",
             f"-DCMAKE_C_COMPILER={opts.cc}", f"-DCRISPLIB_SEARCH_ROOT={SDK}"], folder)
        run(["cmake", "--build", build, "--target", "logo", "logoc", "--parallel", "4"], folder)

    def emit(dialect, target):
        if basic:
            profile = ["--numeric-profile", "portable-integer"] if dialect == "c89" else []
            run([*cli, "--target", target, *profile, "--emit-c", "--allow-crisplib-search",
                 "-o", generated], folder)
        else:
            run([build / "logoc", "--target", dialect, app, "-o", generated], folder)

    for corpus, caller, expected_pairs in programs(language):
        expected = output(language, expected_pairs)
        label = f"{language} search {corpus}"
        if basic and opts.basic_native:
            app.write_text(source(language, caller, "interpreter"))
            check(label + " BBCSDL SYS", [opts.basic_native, app], expected, folder,
                  env=dict(os.environ, LD_PRELOAD=str(shim)))
        app.write_text(source(language, caller, "compiled"))
        if not basic:
            check(label + " interpreter", [build / "logo", app], expected, folder)
        if basic and corpus == "example":
            run([*cli, "--emit-c", "-o", generated], folder, reject="undefined FNclsearchmid")
        for dialect in (("c99",) if corpus == "list" else ("c99", "c89")):
            emit(dialect, "native")
            compiler = [opts.cc, f"-std={dialect}", "-pedantic-errors", *INCLUDES, generated]
            if corpus == "example":
                run([*compiler, "-lm", "-o", binary], folder, reject="cl_search_midpoint")
            run([*compiler, CORE, "-lm", "-o", binary], folder)
            check(f"{label} {dialect} host", [binary], expected, folder)
        if opts.emcc:
            emit("c99", "wasm32-wasi")
            wasm = folder / "app.wasm"
            run([opts.emcc, "-std=c99", "-O2", "-sSTANDALONE_WASM=1", "-sSUPPORT_LONGJMP=wasm",
                 "-sALLOW_MEMORY_GROWTH=0", "-sINITIAL_MEMORY=2097152", "-sSTACK_SIZE=262144",
                 *INCLUDES, generated, CORE, "-lm", "-o", wasm], folder)
            check(label + " Node/WASI", ["node", "--no-warnings", SDK / "tests/basic/run-wasi.mjs", wasm],
                  expected, folder)
        if opts.ack_sdk and corpus != "list":
            ack = opts.ack_sdk
            for model, target, runner in [
                ("em22", "em22", ack / "lib/ack/em_int"), ("em44", "em44", ack / "lib/ack/em_int"),
                ("linux386", "native", opts.i386_runner), ("cpm", "cpm8080", opts.cpm_runner),
            ]:
                if not runner:
                    continue
                emit("c89", target)
                image = folder / ("app.com" if model == "cpm" else "app.out")
                machine = cpm if model == "cpm" and (not basic or corpus != "example") else model
                run([ack / "bin/ack", "-m" + machine, "-.c", *INCLUDES, "-o", image,
                     generated, CORE], folder, env=dict(os.environ, ACKDIR=str(ack)))
                check(f"{label} ACK {machine}", [runner, image], expected, folder)
    if not basic:
        app.write_text("print clsearchmid 0 32768\n")
        run([build / "logoc", "--target", "c89", app, "-o", generated], folder, reject="exact integer")
        stock = folder / "stock"
        run(["cmake", "-S", tree, "-B", stock, "-DBUILD_FOR_HOST=ON", f"-DCMAKE_C_COMPILER={opts.cc}"], folder)
        run(["cmake", "--build", stock, "--target", "logo", "logoc", "--parallel", "4"], folder)
        for corpus, caller, pairs in programs("logo"):
            app.write_text((SDK / "bindings/logo/search-standalone.lgo").read_text() +
                           source(language, caller, "compiled"))
            check("Logo source provider " + corpus, [stock / "logo", app], output(language, pairs), folder)
        app.write_text("print clsearchmid 0 7\n")
        run([stock / "logoc", app, "-o", generated], folder, reject="clsearchmid")


def browser(trees, opts, work):
    browser_test = runpy.run_path(str(Path(__file__).with_name("test-basic-logo-browser.py")))
    public = work / "public"
    cases = []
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
        inputs = {"search.c": CORE, "include/crisp/types.h": SDK / "include/crisp/types.h",
                  "include/crisp/search.h": SDK / "include/crisp/search.h"}
        for name in ("search-interpreter.c", "search-arguments.h", "search-number.h"):
            inputs[name] = SDK / "bindings/logo" / name
        for name, path in inputs.items():
            target = tree / "core/crisplib" / name
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(path, target)
        run(["python3", "scripts/build_wasm.py", "--with-crisplib-search", "--emcc", opts.emcc,
             "--work-dir", work / "wasm-link", "--output", web / "runtime"], tree)
        receipt = json.loads((web / "runtime/build.json").read_text())
        digests = {item["path"]: item["sha256"] for item in receipt["inputs"]}
        for name, path in inputs.items():
            if digests.get("core/crisplib/" + name) != hashlib.sha256(path.read_bytes()).hexdigest():
                raise RuntimeError("missing or incorrect browser runtime source: " + name)
    for language in trees:
        for _, caller, pairs in programs(language):
            cases.append((language, source(language, caller, "standalone"), output(language, pairs), False))
    browser_test["run_workers"](public, cases, opts.chromium)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for option in ("basic", "logo", "basic-native", "ack-sdk", "i386-runner", "cpm-runner",
                   "emcc", "basic-wasm", "chromium", "ack-boot"):
        parser.add_argument("--" + option, type=lambda value: Path(value).resolve())
    parser.add_argument("--cc", default=os.environ.get("CC", "clang"))
    parser.add_argument("--clang-dispatch", action="store_true")
    parser.add_argument("--browser", action="store_true", help="run the isolated Chromium workers")
    opts = parser.parse_args()
    if not (opts.basic or opts.logo):
        parser.error("supply a local checkout with --basic or --logo")
    if opts.browser and ((opts.basic and not opts.basic_wasm) or (opts.logo and not opts.emcc)):
        parser.error("browser BASIC needs --basic-wasm and browser Logo needs --emcc")
    if opts.cpm_runner and not opts.ack_boot:
        parser.error("--cpm-runner needs --ack-boot pointing to the pinned ACK plat/cpm/boot.s")
    if (opts.i386_runner or opts.cpm_runner) and not opts.ack_sdk:
        parser.error("native ACK replay needs --ack-sdk")
    with tempfile.TemporaryDirectory(prefix="crisplib-search-") as temporary:
        work = Path(temporary)
        trees = {name: checkout(name, path, work)
                 for name, path in (("basic", opts.basic), ("logo", opts.logo)) if path}
        if opts.browser:
            browser(trees, opts, work)
        else:
            for language, tree in trees.items():
                qualify(language, tree, opts, work)
                success("crisp.search", "crisp" + language, CORE, FIXTURES[language], __file__)


if __name__ == "__main__":
    main()
