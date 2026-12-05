#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Run bounded JSON tokenization through native, compiled and browser consumers."""
import argparse
import csv
from itertools import groupby
import hashlib
import json
import os
from pathlib import Path
import runpy
import shutil
import tarfile
import tempfile

from catalog_evidence import success

hex_replay = runpy.run_path(str(Path(__file__).with_name("test-hex-basic-logo.py")))
SDK, run, check, shared = (hex_replay[key] for key in ("SDK", "run", "check", "shared"))
FIXTURES = {"basic": SDK / "tests/json-basic/count.bas", "logo": SDK / "tests/json-logo/count.lgo"}
CORE = SDK / "c/core/json.c"
INCLUDES = [f"-I{SDK}", f"-I{SDK / 'include'}"]


def programs(language, combined):
    basic = language == "basic"
    if combined:
        _, caller, expected = next(hex_replay["programs"](language, True))
        if basic:
            caller = caller.replace("110 END", "110 PRINT ;FNcljsonput(0,91):PRINT ;FNcljsonput(1,93)\n"
                                    "120 PRINT ;FNcljsontokens(2,clwritten%):PRINT ;FNcljsonfield(0,2)\n130 END")
        else:
            caller += "print cljsonput 0 91\nprint cljsonput 1 93\nprint cljsontokens 2 :clwritten\nprint cljsonfield 0 2\n"
        yield "combined", caller, [*expected, 0, 0, 1, 2]
        return
    yield "example", FIXTURES[language].read_text(), [-4, *([0] * 9), 4, 4, 6, 7, 1, -4, -4, 0, -4, -2, -4, -4, -1, 0]
    if basic:
        caller = "10 PRINT ;FNcljsonput(0,65585):PRINT ;FNcljsonput(0.5,48):PRINT ;FNcljsontokens(0,1.5)\n20 END\n"
    else:
        caller = "print cljsonput 0 65585\nprint cljsonput 0.5 48\nprint cljsontokens 0 1.5\n"
    yield "rich", caller, [-1, -4, -4]

    with (SDK / "tests/vectors/json.tsv").open() as stream:
        rows = list(csv.DictReader(stream, delimiter="\t"))
    # Split generated programs to stay within the CP/M transient area.
    for batch in range(0, len(rows), 4):
        lines, expected = [], []
        for row in rows[batch:batch+4]:
            data = bytes.fromhex(row["source_hex"])
            index = 0
            for byte, group in groupby(data[:127]):
                count = sum(1 for _ in group)
                if count > 2:
                    if basic:
                        lines += [f"FOR j%={index} TO {index+count-1}", f"r%=FNcljsonput(j%,{byte})", "NEXT"]
                    else:
                        lines += [f'repeat {count} [make "r cljsonput (repcount - 1 + {index}) {byte}]']
                else:
                    for i in range(index, index+count):
                        lines.append(f"r%=FNcljsonput({i},{byte})" if basic else f'make "r cljsonput {i} {byte}')
                index += count
            cap = row["capacity"]
            lines.append(f"PRINT ;FNcljsontokens({len(data)},{cap})" if basic else f"print cljsontokens {len(data)} {cap}")
            expected.append(int(row["result"]))
        if basic:
            lines.append("END")
            lines = [f"{i*10} {line}" for i, line in enumerate(lines, 1)]
        yield f"vectors-{batch//4+1}", "\n".join(lines) + "\n", expected


def source(language, caller, provider, combined):
    if combined:
        caller = hex_replay["source"](language, caller, provider, True)
    if language == "basic" and provider == "interpreter":
        lines = (caller + (SDK / "bindings/basic/json-interpreter.bas").read_text()).splitlines(True)
        return "".join(sorted(lines, key=lambda line: int(line.split()[0])))
    return caller


def native(language, tree, opts, work, modules):
    basic = language == "basic"
    work.mkdir()
    app = work / FIXTURES[language].name
    generated, exe = work / "app.c", work / "app"
    cores = [SDK / f"c/core/{m}.c" for m in modules]
    if basic and opts.basic_native:
        shim = work / "shim.so"
        adapters = [SDK / "bindings/basic" / ("interpreter.c" if m == "crc16" else f"{m}-interpreter.c") for m in modules]
        flags = ["-DCL_BBCSDL_CLANG_DISPATCH"] if opts.clang_dispatch else []
        run([opts.cc, "-std=c99", "-shared", "-fPIC", *flags, *INCLUDES, *adapters, *cores, "-o", shim], work)
        if not opts.combined:
            # RUN clears BBC BASIC variables and reuses the loaded SYS library.
            # Persist only the test phase in a scratch file across the three runs.
            reset = work / "reset.bas"
            reset.write_text(source(language, """10 f%=OPENIN("phase")
20 IF f%=0 THEN phase%=1 ELSE phase%=BGET#f%:CLOSE#f%
30 IF phase%<3 THEN f%=OPENOUT("phase"):BPUT#f%,phase%+1:CLOSE#f%
40 IF phase%=1 THEN PRINT ;FNcljsonput(0,91):RUN
50 IF phase%=2 THEN PRINT ;FNcljsonput(1,93):PRINT ;FNcljsonput(0,91):PRINT ;FNcljsonput(1,93):PRINT ;FNcljsontokens(2,1):PRINT ;FNcljsonfield(0,2):RUN
60 PRINT ;FNcljsonfield(0,2):END
""", "interpreter", False))
            check("BASIC clears staged bytes and token fields on RUN", [opts.basic_native, reset],
                  [0, -4, 0, 0, 1, 2, -4], work, env=dict(os.environ, LD_PRELOAD=str(shim)))
    if not basic:
        build = work / "build"
        roots = ["CRISPLIB_ROOT" if m == "crc16" else f"CRISPLIB_{m.upper()}_ROOT" for m in modules]
        run(["cmake", "-S", tree, "-B", build, "-DBUILD_FOR_HOST=ON", f"-DCMAKE_C_COMPILER={opts.cc}",
             *[f"-D{root}={SDK}" for root in roots]], work)
        run(["cmake", "--build", build, "--target", "logo", "logoc", "--parallel", "3"], work)
        if not opts.combined:
            session = work / "session-tests"
            run(["cmake", "-S", tree, "-B", session, "-DBUILD_TESTING=ON", f"-DCRISPLIB_JSON_ROOT={SDK}",
                 f"-DCMAKE_C_COMPILER={opts.cc}"], work)
            run(["cmake", "--build", session, "--target", "test_host_session", "--parallel", "3"], work)
            result = run(["ctest", "--test-dir", session, "-V", "-R", "^test_host_session$"], work)
            if b"test_json_staging_and_tokens_are_scoped_to_one_program:PASS" not in result:
                raise RuntimeError("the same-session JSON reset fixture did not execute")

    def emit(dialect, target="native"):
        if not basic:
            run([build / "logoc", "--target", dialect, app, "-o", generated], work)
            return
        args = ["--numeric-profile", "portable-integer"] if dialect == "c89" else []
        run(["node", tree / "bin/crispbasic.mjs", "compile", app, "--target", target, "--emit-c",
             "-o", generated, *args, *[f"--allow-crisplib-{m}" for m in modules]], work)

    cpm = shared["cpm_model"](opts.ack_sdk, opts.ack_boot, work) if opts.cpm_runner else None
    for name, caller, expected in programs(language, opts.combined):
        label = f"{language} JSON {name}"
        if basic and opts.basic_native:
            app.write_text(source(language, caller, "interpreter", opts.combined))
            check(label + " BBCSDL", [opts.basic_native, app], expected, work, env=dict(os.environ, LD_PRELOAD=str(shim)))
        app.write_text(source(language, caller, "compiled", opts.combined))
        if not basic:
            check(label + " interpreter", [build / "logo", app], expected, work)
        for dialect in (("c99",) if name == "rich" else ("c99", "c89")):
            emit(dialect)
            cc = [opts.cc, "-std=" + dialect, "-pedantic-errors", *INCLUDES, generated]
            if name == "example":
                run([*cc, "-lm", "-o", exe], work, reject="cl_json_tokens")
            run([*cc, *cores, "-lm", "-o", exe], work)
            check(label + " host " + dialect, [exe], expected, work)
        if opts.emcc:
            emit("c99", "wasm32-wasi")
            wasm = work / "app.wasm"
            run([opts.emcc, "-std=c99", "-O2", "-sSTANDALONE_WASM=1", "-sSUPPORT_LONGJMP=wasm",
                 "-sALLOW_MEMORY_GROWTH=0", "-sINITIAL_MEMORY=2097152", "-sSTACK_SIZE=262144",
                 *INCLUDES, generated, *cores, "-lm", "-o", wasm], work)
            check(label + " Node/WASI", ["node", "--no-warnings", SDK / "tests/basic/run-wasi.mjs", wasm], expected, work)
        ack = opts.ack_sdk
        if ack and name != "rich":
            for model, target, runner in [("em22", "em22", ack / "lib/ack/em_int"), ("em44", "em44", ack / "lib/ack/em_int"),
                                          ("linux386", "native", opts.i386_runner), (cpm, "cpm8080", opts.cpm_runner)]:
                if runner:
                    emit("c89", target)
                    image = work / ("app.com" if model == cpm else "app.out")
                    run([ack / "bin/ack", "-m" + model, "-.c", *INCLUDES, "-o", image, generated, *cores],
                        work, env=dict(os.environ, ACKDIR=str(ack)))
                    check(label + " ACK " + model, [runner, image], expected, work)
    if not opts.combined:
        success("crisp.json", "crisp" + language, CORE, FIXTURES[language], __file__)


def browser(trees, opts, work, modules):
    worker = runpy.run_path(str(Path(__file__).with_name("test-basic-logo-browser.py")))
    public = work / "public"
    if "basic" in trees:
        shutil.copytree(trees["basic"] / "src", public / "basic/src")
        dest = public / "basic/.build/wasm"
        dest.mkdir(parents=True)
        receipt = json.loads((opts.basic_wasm / "build.json").read_text())
        actual = {item["path"]: item["sha256"] for item in receipt["crisplibJsonInputs"]}
        required = ("c/core/json.c", "include/crisp/types.h", "include/crisp/json.h",
                    "bindings/shared/json-stage.h", "vendor/jsmn/jsmn.h", "vendor/jsmn/LICENSE", "LICENSE")
        for name in required:
            if actual.get(name) != hashlib.sha256((SDK / name).read_bytes()).hexdigest():
                raise RuntimeError("incorrect BASIC browser input: " + name)
        # Exercise the distributor entry points before running the interpreter.
        # Both a flat release and its single-file HTML must carry the MIT notices.
        frontend = trees["basic"]
        released = work / "basic-release"
        run(["node", frontend / "scripts/stage-release.mjs", "--from", opts.basic_wasm, "--out", released], work)
        html = work / "offline.html"
        run(["node", frontend / "bin/crispbasic.mjs", "bundle", FIXTURES["basic"], "--target", "web",
             "--profile", "headless", "--module", released / "crispbasic.mjs", "--output", html], work)
        page = html.read_text()
        for notice, path in (("JSMN-LICENSE.txt", "vendor/jsmn/LICENSE"), ("CRISPLIB-LICENSE.txt", "LICENSE")):
            data = (SDK / path).read_bytes()
            if (released / notice).read_bytes() != data or json.dumps(data.decode(), ensure_ascii=False)[1:-1] not in page:
                raise RuntimeError("Incorrect release or offline HTML notice: " + notice)
        for name, key in (("crispbasic.mjs", "moduleSha256"), ("crispbasic.wasm", "wasmSha256")):
            if hashlib.sha256((opts.basic_wasm / name).read_bytes()).hexdigest() != receipt[key]:
                raise RuntimeError("incorrect BASIC browser artifact: " + name)
            shutil.copyfile(released / name, dest / name)
    if "logo" in trees:
        tree = trees["logo"]
        runtime = work / "logo-runtime"
        adapters = []
        if opts.combined:
            adapters += ["hex-interpreter.c", "hex-number.h", "prng-interpreter.c", "prng-number.h", "sort-interpreter.c", "sort-arguments.h",
                         "search-interpreter.c", "search-arguments.h", "search-number.h", "interpreter.c", "parts.h"]
        inputs = {m + ".c": SDK / f"c/core/{m}.c" for m in modules if m != "json"}
        inputs.update({"include/crisp/" + h: SDK / "include/crisp" / h for h in ["types.h", *[m+".h" for m in modules]]})
        inputs.update({a: SDK / "bindings/logo" / a for a in adapters})
        json_sources = ["c/core/json.c", "bindings/logo/json-interpreter.c", "bindings/logo/json-number.h",
                        "bindings/shared/json-stage.h", "vendor/jsmn/jsmn.h", "LICENSE", "vendor/jsmn/LICENSE"]
        inputs.update({name: SDK / name for name in json_sources})
        for name, supplier in inputs.items():
            dest = tree / "core/crisplib" / name
            dest.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(supplier, dest)
        run(["python3", "scripts/build_wasm.py", *["--with-crisplib-" + m for m in modules],
             "--emcc", opts.emcc, "--work-dir", work / "link", "--output", runtime], tree)
        receipt = json.loads((runtime / "build.json").read_text())
        digests = {item["path"]: item["sha256"] for item in receipt["inputs"]}
        for name, supplier in inputs.items():
            if name in ("LICENSE", "vendor/jsmn/LICENSE"):
                output = "CRISPLIB-LICENSE.txt" if name == "LICENSE" else "JSMN-LICENSE.txt"
                if (runtime / output).read_bytes() != supplier.read_bytes():
                    raise RuntimeError("incorrect browser license: " + name)
                continue
            if digests.get("core/crisplib/" + name) != hashlib.sha256(supplier.read_bytes()).hexdigest():
                raise RuntimeError("incorrect browser build source: " + name)
        # Serve the distribution a user can install, including its reviewed notices.
        archive = work / "logo-browser.tar.gz"
        packager = ["python3", "scripts/package_browser.py"]
        run([*packager, "build", "--runtime", runtime, "--output", archive], tree)
        run([*packager, "verify", archive], tree)
        web = public / "logo"
        web.mkdir(parents=True)
        with tarfile.open(archive, "r:gz") as package:
            package.extractall(web, filter="data")
        run([*packager, "verify", web], tree)
    cases = [(lang, source(lang, caller, "standalone", opts.combined), expected, False)
             for lang in trees for _, caller, expected in programs(lang, opts.combined)]
    worker["run_workers"](public, cases, opts.chromium)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("basic", "logo", "basic-native", "emcc", "ack-sdk", "i386-runner", "cpm-runner",
                 "ack-boot", "chromium", "basic-wasm"):
        parser.add_argument("--" + name, type=lambda arg: Path(arg).resolve())
    parser.add_argument("--cc", default=os.environ.get("CC", "clang"))
    for name in ("combined", "browser", "clang-dispatch", "installed"):
        parser.add_argument("--" + name, action="store_true")
    opts = parser.parse_args()
    if not (opts.basic or opts.logo):
        parser.error("supply --basic or --logo")
    if opts.browser and ((opts.basic and not opts.basic_wasm) or (opts.logo and not opts.emcc)):
        parser.error("browser BASIC needs --basic-wasm and browser Logo needs --emcc")
    if (opts.i386_runner or opts.cpm_runner) and not opts.ack_sdk:
        parser.error("guest runners require --ack-sdk")
    if opts.cpm_runner and not opts.ack_boot:
        parser.error("CP/M replay needs --ack-boot")
    modules = ["json", "hex", "crc16", "search", "sort", "prng"] if opts.combined else ["json"]
    with tempfile.TemporaryDirectory(prefix="crisplib-json-front-") as tmp:
        work = Path(tmp)
        trees = {}
        for name in ("basic", "logo"):
            local = getattr(opts, name)
            if local:
                if opts.installed:
                    tree = work / (name + "-source")
                    revision = run(["git", "rev-parse", "HEAD"], local).decode().strip()
                    run(["git", "clone", "--local", "--shared", "--no-checkout", local, tree], work)
                    run(["git", "checkout", "--detach", revision], tree)
                else:
                    tree = shared["checkout"](name, local, work)
                    for module in ("sort", "prng", "hex", "json"):
                        run(["git", "apply", SDK / "bindings" / name / (module + "-frontend.patch")], tree)
                trees[name] = tree
        if opts.browser:
            browser(trees, opts, work, modules)
        else:
            for name, tree in trees.items():
                native(name, tree, opts, work / name, modules)


if __name__ == "__main__":
    main()
