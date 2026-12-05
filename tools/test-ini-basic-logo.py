#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Run bounded INI lookups through native, compiled and browser consumers."""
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

json_replay = runpy.run_path(str(Path(__file__).with_name("test-json-basic-logo.py")))
SDK, run, check, shared, INCLUDES = (json_replay[key] for key in ("SDK", "run", "check", "shared", "INCLUDES"))
FIXTURES = {"basic": SDK / "tests/ini-basic/lookup.bas", "logo": SDK / "tests/ini-logo/lookup.lgo"}
CORE = SDK / "c/core/ini.c"

def packet_lines(language, data, procedures=None):
    """Encode repeated input compactly enough for the CP/M transient area."""
    basic = language == "basic"
    lines = []
    i = 0
    while i < len(data):
        count, stride = 1, 1
        for width in range(1, min(17, len(data) - i + 1)):
            unit = data[i:i + width]
            n = 1
            while data[i + n * width:i + (n + 1) * width] == unit:
                n += 1
            if n >= 3 and n * width > count * stride:
                count, stride = n, width
        if count > 1 and basic:
            lines.append(f"FOR j%=0 TO {count-1}")
        body = []
        for k, byte in enumerate(data[i:i+stride]):
            index = str(i+k) if count == 1 else (f"{i+k}+j%*{stride}" if basic else f"({i+k} + ((repcount - 1) * {stride}))")
            body.append(f"r%=FNcliniput({index},{byte})" if basic else f'make "r cliniput {index} {byte}')
        if count > 1 and not basic:
            # One instruction per line respects the Logo interpreter's line
            # limit even when an entire INI comment repeats across the packet.
            proc = "clpacket" + hashlib.sha256(data).hexdigest()[:12] + "at" + str(i)
            procedures.append(f"to {proc} :offset")
            procedures.extend(f'make "r cliniput (:offset + {k}) {byte}' for k, byte in enumerate(data[i:i+stride]))
            procedures.append("end")
            lines.append(f"repeat {count} [{proc} ({i} + ((repcount - 1) * {stride}))]")
        else:
            lines.extend(body)
        if count > 1 and basic:
            lines.append("NEXT")
        i += count * stride
    return lines


def programs(language, combined):
    basic = language == "basic"
    if combined:
        _, caller, previous = next(json_replay["programs"](language, True))
        # Hex decoding produced a length of one. Use that capacity to read the
        # INI value, then use the returned byte as an input to the hex decoder.
        lines = packet_lines(language, b"\nx\nx=A")
        if basic:
            lines += ["v%=FNclinifield(clwritten%,0):PRINT ;v%:PRINT ;FNclhexpair(v%,70)", "END"]
            caller = caller.replace("130 END", "\n".join(f"{130+i*10} {s}" for i, s in enumerate(lines)))
        else:
            lines += ['make "v clinifield :clwritten 0', 'print :v', 'print clhexpair :v 70']
            caller += "\n".join(lines) + "\n"
        yield "combined", caller, [*previous, 65, 175]
        return
    yield "example", FIXTURES[language].read_text(), [*([0] * 12), 2, 111, 107, -4, -3, 0, -4, -4]
    if basic:
        rich = "10 PRINT ;FNcliniput(0,65585):PRINT ;FNcliniput(0.5,48):PRINT ;FNclinifield(1,0.5)\n20 END\n"
    else:
        rich = "print cliniput 0 65585\nprint cliniput 0.5 48\nprint clinifield 1 0.5\n"
    yield "rich", rich, [-1, -4, -4]
    with (SDK / "tests/vectors/ini-lookup.tsv").open() as stream:
        rows = list(csv.DictReader(stream, delimiter="\t"))
    for batch in range(0, len(rows), 3):
        procedures, lines, expected = [], [], []
        last = None
        for row in rows[batch:batch+3]:
            data = bytes.fromhex(row["request_hex"])
            if data != last:
                lines.extend(packet_lines(language, data, procedures))
                last = data
            cap, field = row["capacity"], row["field"]
            if basic:
                lines.append(f"PRINT ;FNclinifield({cap},{field})")
            else:
                arg = lambda n: "(0 - " + n[1:] + ")" if n.startswith("-") else n
                lines.append(f"print clinifield {arg(cap)} {arg(field)}")
            expected.append(int(row["expected"]))
        if basic:
            lines.append("END")
            lines = [f"{i*10} {line}" for i, line in enumerate(lines, 1)]
        yield f"vectors-{batch//3+1}", "\n".join(procedures + lines) + "\n", expected


def source(language, caller, provider, combined):
    if combined:
        caller = json_replay["source"](language, caller, provider, True)
    if language == "basic" and provider == "interpreter":
        lines = (caller + (SDK / "bindings/basic/ini-interpreter.bas").read_text()).splitlines(True)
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
            # Persist only the test phase in a scratch file across two runs.
            reset = work / "reset.bas"
            reset.write_text(source(language, """10 f%=OPENIN("phase")
20 IF f%<>0 THEN CLOSE#f%:PRINT ;FNcliniput(1,107):END
30 f%=OPENOUT("phase"):CLOSE#f%:PRINT ;FNcliniput(0,10):RUN
""", "interpreter", False))
            check("BASIC clears staged INI requests on RUN", [opts.basic_native, reset],
                  [0, -4], work, env=dict(os.environ, LD_PRELOAD=str(shim)))
    if not basic:
        build = work / "build"
        roots = ["CRISPLIB_ROOT" if m == "crc16" else f"CRISPLIB_{m.upper()}_ROOT" for m in modules]
        run(["cmake", "-S", tree, "-B", build, "-DBUILD_FOR_HOST=ON", f"-DCMAKE_C_COMPILER={opts.cc}",
             *[f"-D{root}={SDK}" for root in roots]], work)
        run(["cmake", "--build", build, "--target", "logo", "logoc", "--parallel", "3"], work)
        if not opts.combined:
            session = work / "session-tests"
            run(["cmake", "-S", tree, "-B", session, "-DBUILD_TESTING=ON", f"-DCRISPLIB_INI_ROOT={SDK}",
                 f"-DCMAKE_C_COMPILER={opts.cc}"], work)
            run(["cmake", "--build", session, "--target", "test_host_session", "--parallel", "3"], work)
            result = run(["ctest", "--test-dir", session, "-V", "-R", "^test_host_session$"], work)
            if b"test_ini_request_is_scoped_to_one_program:PASS" not in result:
                raise RuntimeError("the same-session INI reset fixture did not execute")

    def emit(dialect, target="native"):
        if not basic:
            run([build / "logoc", "--target", dialect, app, "-o", generated], work)
            return
        args = ["--numeric-profile", "portable-integer"] if dialect == "c89" else []
        run(["node", tree / "bin/crispbasic.mjs", "compile", app, "--target", target, "--emit-c",
             "-o", generated, *args, *[f"--allow-crisplib-{m}" for m in modules]], work)

    cpm = shared["cpm_model"](opts.ack_sdk, opts.ack_boot, work) if opts.cpm_runner else None
    for name, caller, expected in programs(language, opts.combined):
        label = f"{language} INI {name}"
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
                run([*cc, "-lm", "-o", exe], work, reject="cl_ini_field")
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
        success("crisp.ini", "crisp" + language, CORE, FIXTURES[language], __file__)


def browser(trees, opts, work, modules):
    worker = runpy.run_path(str(Path(__file__).with_name("test-basic-logo-browser.py")))
    public = work / "public"
    if "basic" in trees:
        shutil.copytree(trees["basic"] / "src", public / "basic/src")
        dest = public / "basic/.build/wasm"
        dest.mkdir(parents=True)
        receipt = json.loads((opts.basic_wasm / "build.json").read_text())
        actual = {item["path"]: item["sha256"] for item in receipt["crisplibIniInputs"]}
        required = ("c/core/ini.c", "include/crisp/ini.h", "bindings/shared/ini-stage.h",
                    "vendor/inih/ini.c", "vendor/inih/ini.h", "vendor/inih/LICENSE.txt", "LICENSE")
        for name in required:
            if actual.get(name) != hashlib.sha256((SDK / name).read_bytes()).hexdigest():
                raise RuntimeError("incorrect BASIC browser input: " + name)
        # Exercise the distributor entry points before running the interpreter.
        # Both a flat release and its single-file HTML must carry the supplier notices.
        frontend = trees["basic"]
        released = work / "basic-release"
        run(["node", frontend / "scripts/stage-release.mjs", "--from", opts.basic_wasm, "--out", released], work)
        html = work / "offline.html"
        run(["node", frontend / "bin/crispbasic.mjs", "bundle", FIXTURES["basic"], "--target", "web",
             "--profile", "headless", "--module", released / "crispbasic.mjs", "--output", html], work)
        page = html.read_text()
        for notice, path in (("INIH-LICENSE.txt", "vendor/inih/LICENSE.txt"), ("CRISPLIB-LICENSE.txt", "LICENSE")):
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
        inputs = {m + ".c": SDK / f"c/core/{m}.c" for m in modules if m not in ("ini", "json")}
        inputs.update({"include/crisp/" + h: SDK / "include/crisp" / h for h in (["types.h"] if opts.combined else []) + [m+".h" for m in modules]})
        inputs.update({a: SDK / "bindings/logo" / a for a in adapters})
        json_sources = ["c/core/json.c", "bindings/logo/json-interpreter.c", "bindings/logo/json-number.h",
                        "bindings/shared/json-stage.h", "vendor/jsmn/jsmn.h", "LICENSE", "vendor/jsmn/LICENSE"]
        if opts.combined:
            inputs.update({name: SDK / name for name in json_sources})
        ini_sources = ["c/core/ini.c", "bindings/logo/ini-interpreter.c", "bindings/logo/ini-number.h",
                       "bindings/shared/ini-stage.h", "vendor/inih/ini.c", "vendor/inih/ini.h",
                       "LICENSE", "vendor/inih/LICENSE.txt"]
        inputs.update({name: SDK / name for name in ini_sources})
        for name, supplier in inputs.items():
            dest = tree / "core/crisplib" / name
            dest.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(supplier, dest)
        run(["python3", "scripts/build_wasm.py", *["--with-crisplib-" + m for m in modules],
             "--emcc", opts.emcc, "--work-dir", work / "link", "--output", runtime], tree)
        receipt = json.loads((runtime / "build.json").read_text())
        digests = {item["path"]: item["sha256"] for item in receipt["inputs"]}
        notices = {"LICENSE": "CRISPLIB-LICENSE.txt", "vendor/jsmn/LICENSE": "JSMN-LICENSE.txt",
                   "vendor/inih/LICENSE.txt": "INIH-LICENSE.txt"}
        for name, supplier in inputs.items():
            if name in notices:
                output = notices[name]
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
        run(["python3", "tests/test_package_browser.py", "--runtime", runtime,
             "BrowserPackageTests.test_exact_inventory_hashes_modes_notices_and_build_binding",
             "BrowserPackageTests.test_optional_notices_match_selected_compilation_profile"], tree)
    cases = [(lang, source(lang, caller, "standalone", opts.combined), expected, False)
             for lang in trees for _, caller, expected in programs(lang, opts.combined)]
    if "basic" in trees:
        cases += [("basic", "10 IF A%=1 THEN PRINT ;FNcliniput(1,107):END\n"
                   "20 PRINT ;FNcliniput(0,10):A%=1:RUN\n", [0, -4], False),
                  ("basic", "10 PRINT ;FNcliniput(0,10):CLEAR:PRINT ;FNcliniput(1,107):END\n",
                   [0, -4], False)]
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
    modules = ["ini", "json", "hex", "crc16", "search", "sort", "prng"] if opts.combined else ["ini"]
    with tempfile.TemporaryDirectory(prefix="crisplib-ini-front-") as tmp:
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
                    for module in ("sort", "prng", "hex", "json", "ini"):
                        run(["git", "apply", SDK / "bindings" / name / (module + "-frontend.patch")], tree)
                trees[name] = tree
        if opts.browser:
            browser(trees, opts, work, modules)
        else:
            for name, tree in trees.items():
                native(name, tree, opts, work / name, modules)


if __name__ == "__main__":
    main()
