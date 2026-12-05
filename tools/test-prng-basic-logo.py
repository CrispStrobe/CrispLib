#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Exercise explicit-state PRNG calls through the BASIC and Logo providers."""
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

sort = runpy.run_path(str(Path(__file__).with_name("test-sort-basic-logo.py")))
SDK, run, check, shared = (sort[key] for key in ("SDK", "run", "check", "shared"))
INCLUDES = [f"-I{SDK}", f"-I{SDK / 'include'}"]
FIXTURES = {"basic": SDK / "tests/prng-basic/next.bas", "logo": SDK / "tests/prng-logo/next.lgo"}
CORE = SDK / "c/core/prng.c"


def programs(language, combined):
    basic = language == "basic"
    if combined:
        _, caller, expected = next(sort["programs"](language, True))
        # Feed a previous module's output back into the PRNG in the same program.
        if basic:
            caller = caller.replace("70 END", "70 PRINT ;FNclprngnext(c%)\n80 END")
        else:
            caller += "print clprngnext (:crc.hi * 256 + :crc.lo)\n"
        yield "combined", caller, [*expected, 8943]
        return
    yield "sequence", FIXTURES[language].read_text(), [171, 29241, 5826, 27638, 4134, 10727, 30098, 0, 0, 0, 0, 171]
    with (SDK / "tests/vectors/prng.tsv").open() as stream:
        rows = list(csv.DictReader(stream, delimiter="\t"))
    if basic:
        caller = "".join(f"{10*i} PRINT ;FNclprngnext({row['state']})\n" for i, row in enumerate(rows, 1))
        caller += "1000 END\n"
    else:
        caller = "".join(f"print clprngnext {row['state']}\n" for row in rows)
    yield "vectors", caller, [int(row["next"]) for row in rows]
    rich = ("10 PRINT ;FNclprngnext(65537):PRINT ;FNclprngnext(1.5)\n20 END\n" if basic else
            "print clprngnext 65537\nprint clprngnext 1.5\n")
    yield "rich", rich, [0, 0]


def source(language, caller, provider, combined):
    if combined:
        caller = sort["source"](language, caller, provider, True)
    if language == "basic" and provider != "compiled":
        lines = (SDK / f"bindings/basic/prng-{provider}.bas").read_text().splitlines()
        caller += "".join(f"{65200 + 10*i} {line}\n" for i, line in enumerate(lines))
    return caller


def qualify(language, tree, opts, work, modules):
    folder = work / language
    folder.mkdir()
    basic = language == "basic"
    app = folder / FIXTURES[language].name
    generated, binary = folder / "program.c", folder / "app"
    cores = [SDK / f"c/core/{name}.c" for name in modules]
    if basic and opts.basic_native:
        shim = folder / "shim.so"
        flags = ["-DCL_BBCSDL_CLANG_DISPATCH"] if opts.clang_dispatch else []
        adapters = [SDK / "bindings/basic" / ("interpreter.c" if m == "crc16" else f"{m}-interpreter.c") for m in modules]
        run([opts.cc, "-std=c99", "-fPIC", "-shared", *flags, *INCLUDES, *adapters, *cores, "-o", shim], folder)
    if not basic:
        build = folder / "build"
        roots = ["CRISPLIB_ROOT" if m == "crc16" else "CRISPLIB_" + m.upper() + "_ROOT" for m in modules]
        run(["cmake", "-S", tree, "-B", build, "-DBUILD_FOR_HOST=ON", f"-DCMAKE_C_COMPILER={opts.cc}",
             *[f"-D{root}={SDK}" for root in roots]], folder)
        run(["cmake", "--build", build, "--target", "logo", "logoc", "--parallel", "4"], folder)

    def emit(dialect, target="native"):
        if basic:
            cli = ["node", tree / "bin/crispbasic.mjs", "compile", app, "--target", target, "--emit-c", "-o", generated]
            args = ["--numeric-profile", "portable-integer"] if dialect == "c89" else []
            run([*cli, *args, *["--allow-crisplib-" + m for m in modules]], folder)
        else:
            run([build / "logoc", "--target", dialect, app, "-o", generated], folder)

    cpm = "cpm"
    if opts.cpm_runner and opts.combined:
        cpm = shared["cpm_model"](opts.ack_sdk, opts.ack_boot, folder)
    for title, caller, expected in programs(language, opts.combined):
        label = f"{language} PRNG {title}"
        if basic and opts.basic_native:
            app.write_text(source(language, caller, "interpreter", opts.combined))
            check(label + " BBCSDL", [opts.basic_native, app], expected, folder, env=dict(os.environ, LD_PRELOAD=str(shim)))
        app.write_text(source(language, caller, "compiled", opts.combined))
        if not basic:
            check(label + " interpreter", [build / "logo", app], expected, folder)
        for dialect in (("c99",) if title == "rich" else ("c89", "c99")):
            emit(dialect)
            cc = [opts.cc, "-std=" + dialect, "-pedantic-errors", *INCLUDES, generated]
            if title == "sequence":
                run([*cc, "-lm", "-o", binary], folder, reject="cl_prng_next")
            run([*cc, *cores, "-lm", "-o", binary], folder)
            check(label + " host " + dialect, [binary], expected, folder)
        if opts.emcc:
            emit("c99", "wasm32-wasi")
            wasm = folder / "app.wasm"
            run([opts.emcc, "-std=c99", "-O2", "-sSTANDALONE_WASM=1", "-sSUPPORT_LONGJMP=wasm",
                 "-sALLOW_MEMORY_GROWTH=0", "-sINITIAL_MEMORY=2097152", "-sSTACK_SIZE=262144",
                 *INCLUDES, generated, *cores, "-lm", "-o", wasm], folder)
            check(label + " Node/WASI", ["node", "--no-warnings", SDK / "tests/basic/run-wasi.mjs", wasm], expected, folder)
        if opts.ack_sdk and title != "rich":
            ack = opts.ack_sdk
            for model, target, runner in [
                ("em22", "em22", ack / "lib/ack/em_int"), ("em44", "em44", ack / "lib/ack/em_int"),
                ("linux386", "native", opts.i386_runner), (cpm, "cpm8080", opts.cpm_runner)
            ]:
                if runner:
                    emit("c89", target)
                    image = folder / ("app.com" if model == cpm else "app.out")
                    run([ack / "bin/ack", "-m" + model, "-.c", *INCLUDES, "-o", image, generated, *cores],
                        folder, env=dict(os.environ, ACKDIR=str(ack)))
                    check(label + " ACK " + model, [runner, image], expected, folder)
    if not opts.combined:
        success("crisp.prng", "crisp" + language, CORE, FIXTURES[language], __file__)


def browser(trees, opts, work, modules):
    worker = runpy.run_path(str(Path(__file__).with_name("test-basic-logo-browser.py")))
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
        adapters = ["prng-interpreter.c", "prng-number.h"]
        headers = ["prng.h"]
        if opts.combined:
            adapters += ["sort-interpreter.c", "sort-arguments.h", "search-interpreter.c", "search-arguments.h",
                         "search-number.h", "interpreter.c", "parts.h"]
            headers += ["crc16.h", "search.h", "sort.h", "types.h"]
        inputs = {m + ".c": SDK / f"c/core/{m}.c" for m in modules}
        inputs.update({a: SDK / "bindings/logo" / a for a in adapters})
        inputs.update({"include/crisp/" + h: SDK / "include/crisp" / h for h in headers})
        for name, supplier in inputs.items():
            dest = tree / "core/crisplib" / name
            dest.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(supplier, dest)
        run(["python3", "scripts/build_wasm.py", *["--with-crisplib-" + m for m in modules],
             "--emcc", opts.emcc, "--work-dir", work / "link", "--output", web / "runtime"], tree)
        receipt = json.loads((web / "runtime/build.json").read_text())
        digests = {item["path"]: item["sha256"] for item in receipt["inputs"]}
        for name, supplier in inputs.items():
            if digests.get("core/crisplib/" + name) != hashlib.sha256(supplier.read_bytes()).hexdigest():
                raise RuntimeError("missing or incorrect browser runtime source: " + name)
    cases = [(lang, source(lang, caller, "standalone", opts.combined), expected, False)
             for lang in trees for _, caller, expected in programs(lang, opts.combined)]
    worker["run_workers"](public, cases, opts.chromium)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("basic", "logo", "basic-native", "emcc", "ack-sdk", "i386-runner", "cpm-runner",
                 "ack-boot", "chromium", "basic-wasm"):
        parser.add_argument("--" + name, type=lambda arg: Path(arg).resolve())
    parser.add_argument("--cc", default=os.environ.get("CC", "clang"))
    for name in ("combined", "browser", "clang-dispatch"):
        parser.add_argument("--" + name, action="store_true")
    opts = parser.parse_args()
    if not (opts.basic or opts.logo):
        parser.error("supply --basic or --logo")
    if opts.browser and ((opts.basic and not opts.basic_wasm) or (opts.logo and not opts.emcc)):
        parser.error("browser BASIC needs --basic-wasm and browser Logo needs --emcc")
    if (opts.i386_runner or opts.cpm_runner) and not opts.ack_sdk:
        parser.error("guest runners require --ack-sdk")
    if opts.combined and opts.cpm_runner and not opts.ack_boot:
        parser.error("combined CP/M replay needs --ack-boot")
    modules = ["prng", "crc16", "search", "sort"] if opts.combined else ["prng"]
    with tempfile.TemporaryDirectory(prefix="crisplib-prng-") as tmp:
        work = Path(tmp)
        trees = {}
        for name in ("basic", "logo"):
            if getattr(opts, name):
                tree = shared["checkout"](name, getattr(opts, name), work)
                for module in ("sort", "prng"):
                    run(["git", "apply", SDK / "bindings" / name / (module + "-frontend.patch")], tree)
                trees[name] = tree
        if opts.browser:
            browser(trees, opts, work, modules)
        else:
            for name, tree in trees.items():
                qualify(name, tree, opts, work, modules)


if __name__ == "__main__":
    main()
