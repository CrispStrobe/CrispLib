#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Run bounded hexadecimal decoding through native, compiled and browser consumers."""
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

prng = runpy.run_path(str(Path(__file__).with_name("test-prng-basic-logo.py")))
SDK, run, check, shared = (prng[key] for key in ("SDK", "run", "check", "shared"))
FIXTURES = {"basic": SDK / "tests/hex-basic/decode.bas", "logo": SDK / "tests/hex-logo/decode.lgo"}
CORE = SDK / "c/core/hex.c"
INCLUDES = [f"-I{SDK}", f"-I{SDK / 'include'}"]


def vectors():
    with (SDK / "tests/vectors/hex.tsv").open() as stream:
        for row in csv.DictReader(stream, delimiter="\t"):
            yield (bytes.fromhex(row["source_hex"]), int(row["capacity"]),
                   int(row["status"]), bytes.fromhex(row["output_hex"]))


def vector_program(language, rows):
    width = max(1, max(len(raw) for raw, _, _, _ in rows))
    room = max(cap for _, cap, _, _ in rows) + 1  # include a boundary canary
    if language == "basic":
        lines = [f"DIM clhexsrc%({width-1}),clhexdst%({room-1})"]
    else:
        lines = ["to clhexread :i"]
        lines += [f"  if :i = {i} [output :s{i}]" for i in range(width)]
        lines += ["  output -1", "end", "to clhexwrite :i :byte"]
        lines += [f'  if :i = {i} [make "d{i} :byte stop]' for i in range(room)]
        lines += ['  print "out.of.bounds', "end"]
    expected = []
    for raw, cap, status, decoded in rows:
        if language == "basic":
            lines += [f"clhexsrc%({i})={byte}" for i, byte in enumerate(raw)]
            lines += [f"clhexdst%({i})=77" for i in range(room)]
            lines += [f"clhexlen%={len(raw)}:clhexcap%={cap}:GOSUB 60000",
                      "PRINT ;clstatus%:PRINT ;clwritten%"]
            lines += [f"PRINT ;clhexdst%({i})" for i in range(room)]
        else:
            lines += [f'make "s{i} {byte}' for i, byte in enumerate(raw)]
            lines += [f'make "d{i} 77' for i in range(room)]
            lines += [f"clhexdecode {len(raw)} {cap}", "print :clstatus", "print :clwritten"]
            lines += [f"print :d{i}" for i in range(room)]
        expected += [status, len(decoded), *decoded, *([77] * (room - len(decoded)))]
    if language == "basic":
        lines.append("END")
        lines = [f"{i*10} {line}" for i, line in enumerate(lines, 1)]
    return "\n".join(lines) + "\n", expected


def programs(language, combined):
    example = FIXTURES[language].read_text()
    expected = [0, 3, 0, 175, 255, 77, 2, 0, 1, 0, 0, 77, 1, 1]
    if combined:
        _, caller, previous = next(prng["programs"](language, True))
        if language == "basic":
            # Preserve previous numbered calls and add the output codes for 'Af'.
            caller = caller.replace("80 END", """80 DIM clhexsrc%(1),clhexdst%(0)
90 clhexlen%=2:clhexcap%=1:clhexsrc%(0)=65:clhexsrc%(1)=102:GOSUB 60000
100 PRINT ;clstatus%:PRINT ;clwritten%:PRINT ;clhexdst%(0)
110 END""")
        else:
            caller = """to clhexread :i
  if :i = 0 [output 65]
  output 102
end
to clhexwrite :i :byte
  make "decoded :byte
end
""" + caller + """clhexdecode 2 1
print :clstatus
print :clwritten
print :decoded
"""
        yield "combined", caller, [*previous, 0, 1, 175]
        return
    yield "example", example, expected
    if language == "basic":
        rich = "10 DIM clhexsrc%(0),clhexdst%(0)\n20 PRINT ;FNclhexpair(48.5,48):PRINT ;FNclhexpair(48,65584)\n30 END\n"
        yield "rich", rich, [-1, -1]
    else:
        rich = ("print clhexpair 48.5 48\nprint clhexpair 48 65584\n"
                "print clhexcount 2.5\nprint clhexcount 32768\n")
        yield "rich", rich, [-1, -1, -1, -1]
    data = list(vectors())
    # Keep each compiled CP/M image within the guest's transient program area.
    for i in range(0, len(data), 3):
        yield f"vectors-{i//3+1}", *vector_program(language, data[i:i+3])


def source(language, caller, provider, combined):
    directory = SDK / "bindings" / language
    if combined:
        caller = prng["source"](language, caller, provider, True)
    if language == "logo":
        if "clhexdecode" not in caller:
            return caller
        return (directory / "hex.lgo").read_text() + caller
    # BBCSDL sorts numbered input on LOAD, while the compiler also accepts
    # the ascending lines directly.
    caller += (directory / "hex.bas").read_text()
    if provider != "compiled":
        caller += (directory / f"hex-{provider}.bas").read_text()
    return "".join(sorted(caller.splitlines(True), key=lambda line: int(line.split()[0])))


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
    if not basic:
        build = work / "build"
        roots = ["CRISPLIB_ROOT" if m == "crc16" else f"CRISPLIB_{m.upper()}_ROOT" for m in modules]
        run(["cmake", "-S", tree, "-B", build, "-DBUILD_FOR_HOST=ON", f"-DCMAKE_C_COMPILER={opts.cc}",
             *[f"-D{root}={SDK}" for root in roots]], work)
        run(["cmake", "--build", build, "--target", "logo", "logoc", "--parallel", "3"], work)

    def emit(dialect, target="native"):
        if not basic:
            run([build / "logoc", "--target", dialect, app, "-o", generated], work)
            return
        args = ["--numeric-profile", "portable-integer"] if dialect == "c89" else []
        run(["node", tree / "bin/crispbasic.mjs", "compile", app, "--target", target, "--emit-c",
             "-o", generated, *args, *[f"--allow-crisplib-{m}" for m in modules]], work)

    cpm = shared["cpm_model"](opts.ack_sdk, opts.ack_boot, work) if opts.cpm_runner else None
    for name, caller, expected in programs(language, opts.combined):
        label = f"{language} hex {name}"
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
                run([*cc, "-lm", "-o", exe], work, reject="cl_hex_pair")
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
        success("crisp.hex", "crisp" + language, CORE, FIXTURES[language], __file__)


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
        adapters = ["hex-interpreter.c", "hex-number.h"]
        if opts.combined:
            adapters += ["prng-interpreter.c", "prng-number.h", "sort-interpreter.c", "sort-arguments.h",
                         "search-interpreter.c", "search-arguments.h", "search-number.h", "interpreter.c", "parts.h"]
        inputs = {m + ".c": SDK / f"c/core/{m}.c" for m in modules}
        inputs.update({"include/crisp/" + h: SDK / "include/crisp" / h for h in ["types.h", *[m+".h" for m in modules]]})
        inputs.update({a: SDK / "bindings/logo" / a for a in adapters})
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
                raise RuntimeError("incorrect browser build source: " + name)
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
    modules = ["hex", "crc16", "search", "sort", "prng"] if opts.combined else ["hex"]
    with tempfile.TemporaryDirectory(prefix="crisplib-hex-front-") as tmp:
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
                    for module in ("sort", "prng", "hex"):
                        run(["git", "apply", SDK / "bindings" / name / (module + "-frontend.patch")], tree)
                trees[name] = tree
        if opts.browser:
            browser(trees, opts, work, modules)
        else:
            for name, tree in trees.items():
                native(name, tree, opts, work / name, modules)


if __name__ == "__main__":
    main()
