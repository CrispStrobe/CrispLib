#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Exercise signed Q8.8 multiplication through the installed BASIC and Logo frontends."""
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

from catalog_evidence import success

previous = runpy.run_path(str(Path(__file__).with_name("test-ini-basic-logo.py")))
SDK, run, check, shared, INCLUDES = (previous[key] for key in ("SDK", "run", "check", "shared", "INCLUDES"))
FIXTURES = {"basic": SDK / "tests/q8-basic/multiply.bas", "logo": SDK / "tests/q8-logo/multiply.lgo"}
PREVIOUS = ["ini", "json", "hex", "crc16", "search", "sort", "prng"]
CORE = SDK / "c/core/q8.c"


def programs(language, combined):
    basic = language == "basic"
    if combined:
        _, caller, expected = next(previous["programs"](language, True))
        if basic:
            caller = caller.replace(" END\n", " PRINT ;FNclq8mul(v%,128):END\n")
        else:
            caller += "print clq8mul :v 128\n"
        yield "combined", caller, [*expected, 33]
        return
    yield "example", FIXTURES[language].read_text(), [576, -1, -32768]
    with (SDK / "tests/vectors/q8.tsv").open() as stream:
        rows = list(csv.DictReader(stream, delimiter="\t"))
    # Keep the largest generated application within the CP/M transient area.
    for start in range(0, len(rows), 12):
        lines, expected = [], []
        for i, row in enumerate(rows[start:start + 12], 1):
            a, b = row["a"], row["b"]
            if basic:
                lines.append(f"{i*10} PRINT ;FNclq8mul({a},{b})")
            else:
                lines.append(f"print (clq8mul ({a}) ({b}))")
            expected.append(int(row["expected"]))
        if basic:
            lines.append("900 END")
        yield f"vectors-{start//12+1}", "\n".join(lines) + "\n", expected


def source(language, caller, mode, combined):
    if combined:
        caller = previous["source"](language, caller, mode, True)
    if language == "basic" and mode == "interpreter":
        lines = (caller + (SDK / "bindings/basic/q8-interpreter.bas").read_text()).splitlines(True)
        caller = "".join(sorted(lines, key=lambda line: int(line.split()[0])))
    return caller


def native(language, tree, opts, work, modules):
    basic = language == "basic"
    build, app, generated, exe = work / "build", work / FIXTURES[language].name, work / "app.c", work / "app"
    core = [SDK / f"c/core/{m}.c" for m in modules]
    if basic:
        if opts.basic_native:
            shim = work / "shim.so"
            adapters = [SDK / "bindings/basic" / ("interpreter.c" if m == "crc16" else f"{m}-interpreter.c") for m in modules]
            flags = ["-DCL_BBCSDL_CLANG_DISPATCH"] if opts.clang_dispatch else []
            run([opts.cc, "-std=c99", "-shared", "-fPIC", *flags, *INCLUDES, *adapters, *core, "-o", shim], work)
    else:
        roots = ["CRISPLIB_ROOT" if m == "crc16" else f"CRISPLIB_{m.upper()}_ROOT" for m in modules]
        run(["cmake", "-S", tree, "-B", build, "-DBUILD_FOR_HOST=ON", f"-DCMAKE_C_COMPILER={opts.cc}",
             *[f"-D{root}={SDK}" for root in roots]], work)
        run(["cmake", "--build", build, "--target", "logo", "logoc", "--parallel", "3"], work)

    def emit(dialect, target="native"):
        if basic:
            compact = ["--numeric-profile", "portable-integer"] if dialect == "c89" else []
            run(["node", tree / "bin/crispbasic.mjs", "compile", app, "--target", target, "--emit-c",
                 "-o", generated, *compact, *[f"--allow-crisplib-{m}" for m in modules]], work)
        else:
            run([build / "logoc", "--target", dialect, app, "-o", generated], work)

    ack = opts.ack_sdk
    cpm = shared["cpm_model"](ack, opts.ack_boot, work) if opts.cpm_runner else None
    for name, caller, expected in programs(language, opts.combined):
        label = f"{language} Q8.8 {name}"
        if basic and opts.basic_native:
            app.write_text(source(language, caller, "interpreter", opts.combined))
            check(label + " BBCSDL", [opts.basic_native, app], expected, work, env=dict(os.environ, LD_PRELOAD=str(shim)))
        app.write_text(source(language, caller, "compiled", opts.combined))
        if not basic:
            check(label + " interpreter", [build / "logo", app], expected, work)
        for dialect in ["c99", "c89"]:
            emit(dialect)
            cc = [opts.cc, "-std=" + dialect, "-pedantic-errors", *INCLUDES, generated]
            if name == "example":
                run([*cc, "-lm", "-o", exe], work, reject="cl_q8_mul_sat")
            run([*cc, *core, "-lm", "-o", exe], work)
            check(label + " host " + dialect, [exe], expected, work)
        if opts.emcc:
            emit("c99", "wasm32-wasi")
            wasm = work / "app.wasm"
            run([opts.emcc, "-std=c99", "-O2", "-sSTANDALONE_WASM=1", "-sSUPPORT_LONGJMP=wasm",
                 "-sALLOW_MEMORY_GROWTH=0", "-sINITIAL_MEMORY=2097152", "-sSTACK_SIZE=262144",
                 *INCLUDES, generated, *core, "-lm", "-o", wasm], work)
            check(label + " Node/WASI", ["node", "--no-warnings", SDK / "tests/basic/run-wasi.mjs", wasm], expected, work)
        if ack:
            for model, target, runner in [("em22", "em22", ack / "lib/ack/em_int"), ("em44", "em44", ack / "lib/ack/em_int"),
                                          ("linux386", "native", opts.i386_runner), (cpm, "cpm8080", opts.cpm_runner)]:
                if runner:
                    emit("c89", target)
                    image = work / ("app.com" if model == cpm else "app.out")
                    run([ack / "bin/ack", "-m" + model, "-.c", *INCLUDES, "-o", image, generated, *core], work,
                        env=dict(os.environ, ACKDIR=str(ack)))
                    check(label + " ACK " + model, [runner, image], expected, work)
    if not opts.combined:
        for arg in ["0.5", "32768", "-32769"]:
            if basic:
                caller = f"10 PRINT ;FNclq8mul(256,{arg})\n20 END\n"
                if opts.basic_native:
                    trap = '5 ON ERROR PRINT ;ERR:END\n' + caller
                    app.write_text(source(language, trap, "interpreter", False))
                    check(f"BASIC native rejects {arg}", [opts.basic_native, app], [20], work,
                          env=dict(os.environ, LD_PRELOAD=str(shim)))
            else:
                caller = f"print (clq8mul 256 ({arg}))\n"
                app.write_text(caller)
                run([build / "logo", app], work, reject="doesn't like")
                run([build / "logoc", "--target", "c89", app, "-o", generated], work,
                    reject="compact C89 requires an exact integer")
            app.write_text(caller)
            emit("c99")
            run([opts.cc, "-std=c99", *INCLUDES, generated, *core, "-lm", "-o", exe], work)
            run([exe], work, reject="requires signed 16-bit integers")
            if basic and arg != "0.5":
                emit("c89")
                run([opts.cc, "-std=c89", *INCLUDES, generated, *core, "-lm", "-o", exe], work)
                run([exe], work, reject="requires signed 16-bit integers")
        success("crisp.q8", "crisp" + language, CORE, FIXTURES[language], __file__)


def basic_browser(tree, opts, public, work):
    shutil.copytree(tree / "src", public / "basic/src")
    release = work / "basic-release"
    run(["node", tree / "scripts/stage-release.mjs", "--from", opts.basic_wasm, "--out", release], work)
    receipt = json.loads((opts.basic_wasm / "build.json").read_text())
    inputs = {item["path"]: item["sha256"] for item in receipt["crisplibQ8Inputs"]}
    for path in ("include/crisp/types.h", "include/crisp/search.h", "include/crisp/q8.h", "c/core/q8.c", "LICENSE"):
        if inputs.get(path) != hashlib.sha256((SDK / path).read_bytes()).hexdigest():
            raise RuntimeError("incorrect BASIC browser input: " + path)
    html = work / "offline.html"
    run(["node", tree / "bin/crispbasic.mjs", "bundle", FIXTURES["basic"], "--target", "web", "--profile", "headless",
         "--module", release / "crispbasic.mjs", "--output", html], work)
    notice = (SDK / "LICENSE").read_bytes()
    if (release / "CRISPLIB-LICENSE.txt").read_bytes() != notice or json.dumps(notice.decode())[1:-1] not in html.read_text():
        raise RuntimeError("CrispLib notice missing from BASIC package")
    dest = public / "basic/.build/wasm"
    dest.mkdir(parents=True)
    for name in ("crispbasic.mjs", "crispbasic.wasm"):
        shutil.copyfile(release / name, dest / name)


def logo_browser(tree, opts, public, work, modules):
    runtime = work / "runtime"
    # The package tool's reviewed source inventory names where each SDK file is staged.
    inventory = runpy.run_path(str(tree / "scripts/package_browser.py"))["CRISPLIB_MODULE_INPUTS"]
    files = {"LICENSE": "LICENSE"}
    for module in modules:
        feature = "CRISPLIB_LOGO" if module == "crc16" else f"CRISPLIB_LOGO_{module.upper()}"
        for name in inventory[feature]:
            if "/" in name:
                files[name] = name
            elif name == module + ".c":
                files[name] = "c/core/" + name
            else:
                files[name] = "bindings/logo/" + name
    for path in ("types.h", "search.h"):
        files["include/crisp/" + path] = "include/crisp/" + path
    if opts.combined:
        for path in ("vendor/jsmn/LICENSE", "vendor/inih/LICENSE.txt"):
            files[path] = path
    for dest, src in files.items():
        p = tree / "core/crisplib" / dest
        p.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(SDK / src, p)
    run(["python3", "scripts/build_wasm.py", *["--with-crisplib-" + m for m in modules],
         "--emcc", opts.emcc, "--work-dir", work / "link", "--output", runtime], tree)
    inputs = {r["path"]: r["sha256"] for r in json.loads((runtime / "build.json").read_text())["inputs"]}
    for dest, src in files.items():
        if "LICENSE" not in dest and inputs.get("core/crisplib/" + dest) != hashlib.sha256((SDK / src).read_bytes()).hexdigest():
            raise RuntimeError("incorrect Logo browser input: " + dest)
    package = work / "logo.tar.gz"
    run(["python3", "scripts/package_browser.py", "build", "--runtime", runtime, "--output", package], tree)
    run(["python3", "scripts/package_browser.py", "verify", package], tree)
    web = public / "logo"
    web.mkdir(parents=True)
    with tarfile.open(package) as archive:
        archive.extractall(web, filter="data")
    run(["python3", "tests/test_package_browser.py", "--runtime", runtime,
         "BrowserPackageTests.test_exact_inventory_hashes_modes_notices_and_build_binding",
         "BrowserPackageTests.test_optional_notices_match_selected_compilation_profile"], tree)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("basic", "logo", "basic-native", "emcc", "ack-sdk", "i386-runner", "cpm-runner",
                 "ack-boot", "chromium", "basic-wasm"):
        parser.add_argument("--" + name, type=lambda arg: Path(arg).resolve())
    parser.add_argument("--installed", action="store_true", help="use the supplied frontend trees (default)")
    parser.add_argument("--cc", default=os.environ.get("CC", "clang"))
    for name in ("combined", "browser", "clang-dispatch"):
        parser.add_argument("--" + name, action="store_true")
    opts = parser.parse_args()
    if not (opts.basic or opts.logo):
        parser.error("supply --basic or --logo pointing to an installed frontend revision")
    if opts.browser and ((opts.basic and not opts.basic_wasm) or (opts.logo and not opts.emcc)):
        parser.error("BASIC browser needs --basic-wasm and Logo browser needs --emcc")
    if opts.cpm_runner and not (opts.ack_sdk and opts.ack_boot):
        parser.error("CP/M needs an ACK SDK and boot file")
    modules = ["q8", *PREVIOUS] if opts.combined else ["q8"]
    with tempfile.TemporaryDirectory(prefix="crisplib-q8-") as tmp:
        work = Path(tmp)
        public = work / "public"
        cases = []
        for language in ("basic", "logo"):
            tree = getattr(opts, language)
            if not tree:
                continue
            local = work / language
            local.mkdir()
            if not opts.browser:
                native(language, tree, opts, local, modules)
                continue
            if language == "basic":
                basic_browser(tree, opts, public, local)
            else:
                checkout = local / "source"
                run(["git", "clone", "--local", "--shared", tree, checkout], local)
                logo_browser(checkout, opts, public, local, modules)
            cases.extend((language, source(language, caller, "standalone", opts.combined), expected, False)
                         for _, caller, expected in programs(language, opts.combined))
        if cases and not opts.combined:
            if opts.basic:
                for arg in ["0.5", "32768", "-32769"]:
                    cases.append(("basic", f"10 ON ERROR PRINT ;ERR:END\n20 PRINT ;FNclq8mul(256,{arg})\n", [20], False))
            if opts.logo:
                for arg in ["0.5", "32768", "-32769"]:
                    cases.append(("logo", f'catch "error [print (clq8mul 256 ({arg}))]\nprint 17\n', [17], False))
                cases.append(("logo", 'print clq8mul 256 "bad\n', [], True))
        if cases:
            worker = runpy.run_path(str(Path(__file__).with_name("test-basic-logo-browser.py")))
            worker["run_workers"](public, cases, opts.chromium)


if __name__ == "__main__":
    main()
