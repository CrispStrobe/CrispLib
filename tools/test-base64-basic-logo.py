#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Exercise bounded Base64 decoding through the installed BASIC and Logo frontends."""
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

previous = runpy.run_path(str(Path(__file__).with_name("test-q8-basic-logo.py")))
SDK, run, check, shared, INCLUDES = (previous[key] for key in ("SDK", "run", "check", "shared", "INCLUDES"))
FIXTURES = {"basic": SDK / "tests/base64-basic/decode.bas", "logo": SDK / "tests/base64-logo/decode.lgo"}
PREVIOUS = ["q8", "ini", "json", "hex", "crc16", "search", "sort", "prng"]
CORE = SDK / "c/core/base64.c"


def programs(language, combined):
    basic = language == "basic"
    if combined:
        if not basic:
            yield "combined", (SDK / "tests/base64-logo/combined.lgo").read_text(), [1, 3, 21, 171, 1, 33, 175]
            return
        _, prior, expected = next(previous["programs"](language, True))
        # Decode "QQ==" and pass the resulting ASCII 'A' to the hex module.
        program = prior.replace(":END\n", "\n") + (
            "210 r%=FNclb64put(0,81):r%=FNclb64put(1,81)\n"
            "220 r%=FNclb64put(2,61):r%=FNclb64put(3,61)\n"
            "230 PRINT ;FNclhexpair(FNclb64read(1,0),70):END\n")
        yield "combined", program, [*expected, 175]
        return
    yield "example", FIXTURES[language].read_text(), [0, 0, 0, 0, 0, 0, -2, 3, 0, 255, 128, -3, -2, -4, -4]

    if basic:
        limits = ("10 FOR i%=0 TO 123:r%=FNclb64put(i%,47):NEXT\n"
                  "20 PRINT ;FNclb64read(92,-1):PRINT ;FNclb64read(93,-1):PRINT ;FNclb64read(93,92)\n"
                  "30 FOR i%=0 TO 123:r%=FNclb64put(i%,47):NEXT\n"
                  "40 PRINT ;FNclb64put(124,47):PRINT ;FNclb64read(93,-1)\n"
                  "50 PRINT ;FNclb64put(0,256):PRINT ;FNclb64put(-1,0):PRINT ;FNclb64read(0,-1):END\n")
    else:
        limits = ('repeat 124 [make "r clb64put (repcount - 1) 47]\n'
                  'print clb64read 92 (0 - 1)\nprint clb64read 93 (0 - 1)\nprint clb64read 93 92\n'
                  'repeat 124 [make "r clb64put (repcount - 1) 47]\n'
                  'print clb64put 124 47\nprint clb64read 93 (0 - 1)\n'
                  'print clb64put 0 256\nprint clb64put (0 - 1) 0\nprint clb64read 0 (0 - 1)\n')
    yield "limits", limits, [-2, 93, 255, -4, -4, -1, 0, 0]

    def call(name, a, b):
        if basic:
            return f"FNclb64{name}({a},{b})"
        arg = lambda n: str(n) if n >= 0 else f"(0 - {-n})"
        return f"clb64{name} {arg(a)} {arg(b)}"

    with (SDK / "tests/vectors/base64.tsv").open() as stream:
        rows = list(csv.DictReader(stream, delimiter="\t"))
    for start in range(0, len(rows), 4):
        lines, expected = [], []
        for row in rows[start:start+4]:
            encoded, decoded = bytes.fromhex(row["source_hex"]), bytes.fromhex(row["output_hex"])
            cap, status = int(row["capacity"]), int(row["status"])
            for i, byte in enumerate(encoded or [0]):
                stage = call("put", i if encoded else -1, byte)
                lines.append(("r%=" if basic else 'make "r ') + stage)
            for field in [-1, *range(len(decoded))]:
                lines.append(("PRINT ;" if basic else "print ") + call("read", cap, field))
                expected.append(-status if status else (len(decoded) if field == -1 else decoded[field]))
        if basic:
            lines = [f"{i*10} {line}" for i, line in enumerate([*lines, "END"], 1)]
        yield f"vectors-{start//4+1}", "\n".join(lines) + "\n", expected


def source(language, caller, mode, combined):
    if combined and language == "basic":
        caller = previous["source"](language, caller, mode, True)
    if language == "basic" and mode == "interpreter":
        lines = (caller + (SDK / "bindings/basic/base64-interpreter.bas").read_text()).splitlines(True)
        caller = "".join(sorted(lines, key=lambda line: int(line.split()[0])))
    return caller


def native(language, tree, opts, work, modules, fixtures, cases, prepare, missing_symbol):
    basic = language == "basic"
    build, app, generated, exe = work / "build", work / fixtures[language].name, work / "app.c", work / "app"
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
                 "-o", generated, *compact, *["--allow-crisplib-" + m.replace("_", "-") for m in modules]], work)
        else:
            run([build / "logoc", "--target", dialect, app, "-o", generated], work)

    ack = opts.ack_sdk
    cpm = shared["cpm_model"](ack, opts.ack_boot, work) if opts.cpm_runner else None
    for name, caller, expected in cases(language, opts.combined):
        label = f"{language} {modules[0]} {name}"
        if basic and opts.basic_native:
            app.write_text(prepare(language, caller, "interpreter", opts.combined))
            check(label + " BBCSDL", [opts.basic_native, app], expected, work, env=dict(os.environ, LD_PRELOAD=str(shim)))
        app.write_text(prepare(language, caller, "compiled", opts.combined))
        if not basic:
            check(label + " interpreter", [build / "logo", app], expected, work)
        for dialect in ["c99", "c89"]:
            emit(dialect)
            cc = [opts.cc, "-std=" + dialect, "-pedantic-errors", *INCLUDES, generated]
            if name == "example":
                run([*cc, "-lm", "-o", exe], work, reject=missing_symbol)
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


def basic_browser(tree, opts, public, work, fixture, module, receipt_key):
    shutil.copytree(tree / "src", public / "basic/src")
    release = work / "basic-release"
    run(["node", tree / "scripts/stage-release.mjs", "--from", opts.basic_wasm, "--out", release], work)
    receipt = json.loads((opts.basic_wasm / "build.json").read_text())
    inputs = {item["path"]: item["sha256"] for item in receipt[receipt_key]}
    for path in ("include/crisp/types.h", f"bindings/shared/{module}-stage.h", f"include/crisp/{module}.h", f"c/core/{module}.c", "LICENSE"):
        if inputs.get(path) != hashlib.sha256((SDK / path).read_bytes()).hexdigest():
            raise RuntimeError("incorrect BASIC browser input: " + path)
    html = work / "offline.html"
    run(["node", tree / "bin/crispbasic.mjs", "bundle", fixture, "--target", "web", "--profile", "headless",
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
    for path in ("types.h",):
        files["include/crisp/" + path] = "include/crisp/" + path
    if opts.combined:
        for path in ("vendor/jsmn/LICENSE", "vendor/inih/LICENSE.txt"):
            files[path] = path
    for dest, src in files.items():
        p = tree / "core/crisplib" / dest
        p.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(SDK / src, p)
    run(["python3", "scripts/build_wasm.py", *["--with-crisplib-" + m.replace("_", "-") for m in modules],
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


def main(module="base64", fixtures=FIXTURES, cases_for=programs, prepare=source,
         dependencies=PREVIOUS, missing_symbol="cl_base64_decode", receipt_key="crisplibBase64Inputs",
         put_name="clb64put", replay=__file__):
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
    modules = [module, *dependencies] if opts.combined else [module]
    with tempfile.TemporaryDirectory(prefix="crisplib-" + module + "-") as tmp:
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
                native(language, tree, opts, local, modules, fixtures, cases_for, prepare, missing_symbol)
                if not opts.combined:
                    success("crisp." + module, "crisp" + language, SDK / f"c/core/{module}.c", fixtures[language], replay)
                continue
            if language == "basic":
                basic_browser(tree, opts, public, local, fixtures["basic"], module, receipt_key)
            else:
                checkout = local / "source"
                run(["git", "clone", "--local", "--shared", tree, checkout], local)
                logo_browser(checkout, opts, public, local, modules)
            cases.extend((language, prepare(language, caller, "standalone", opts.combined), expected, False)
                         for _, caller, expected in cases_for(language, opts.combined))
        if cases and not opts.combined and opts.logo:
            cases.append(("logo", f'print {put_name} 0 "bad\n', [], True))
        if cases:
            worker = runpy.run_path(str(Path(__file__).with_name("test-basic-logo-browser.py")))
            worker["run_workers"](public, cases, opts.chromium)


if __name__ == "__main__":
    main()
