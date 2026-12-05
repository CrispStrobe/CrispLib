#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Run real BASIC/Logo programs against CrispLib from local, pinned consumer sources."""

import argparse
import csv
import os
import platform
import subprocess
import tempfile
from pathlib import Path
from catalog_evidence import success

SDK = Path(__file__).resolve().parents[1]
CORE = SDK / "c/core/crc16.c"
INCLUDES = [f"-I{SDK}", f"-I{SDK / 'include'}"]
PINS = {
    "basic": "607e95dde7c47a33eaa050f81e917cf92b1635ff",
    "logo": "df8f7d521f8d43fb8a05ca278546bf44097bc55d",
}


def run(argv, cwd, *, env=None, reject=None):
    result = subprocess.run(argv, cwd=cwd, env=env, capture_output=True, timeout=180)
    if reject is None and result.returncode == 0:
        return result.stdout
    log = (result.stdout + result.stderr).decode(errors="replace")
    if reject and result.returncode != 0 and reject in log:
        return
    raise RuntimeError(f"{argv} returned {result.returncode}\n{log}")


def checkout(language, source, work):
    checkout = work / (language + "-source")
    run(["git", "clone", "--local", "--shared", "--no-checkout", source, checkout], work)
    run(["git", "checkout", "--detach", PINS[language]], checkout)
    run(["git", "apply", SDK / "bindings" / language / "frontend.patch"], checkout)
    return checkout


def corpus(language, directory):
    basic = language == "basic"
    suffix = "bas" if basic else "lgo"
    demo = (SDK / "tests" / language / f"crc16.{suffix}").read_text()
    lines = demo.splitlines()
    if basic:
        assert lines.pop() == "END"
    else:
        start = lines.index("end") + 1
        demo_main = lines[start:]
        lines = lines[:start]
    expected = [65535, 10673, 51700, -1, -1, -1] if basic else [
        255, 255, 41, 177, 201, 244, -1, -1, -1]
    procedures = []
    with (SDK / "tests/vectors/crc16.tsv").open() as vectors:
        for index, row in enumerate(csv.DictReader(vectors, delimiter="\t")):
            if not basic:
                name = f"vector{index}"
                procedures.append(name)
                lines.append(f"to {name}")
            seed = int(row["seed_hex"], 16)
            data = bytes.fromhex(row["input_hex"])
            value = int(row["expected_hex"], 16)
            if basic:
                lines.append(f"c%={seed}")
            else:
                lines.extend([f'make "hi {seed >> 8}', f'make "lo {seed & 255}'])
            # Represent ascending ranges with a language loop to fit smaller images.
            if len(data) >= 3 and list(data) == list(range(data[0], data[-1] + 1)):
                if basic:
                    lines.extend([f"FOR i%={data[0]} TO {data[-1]}", "c%=FNclcrc16(c%,i%)", "NEXT"])
                else:
                    lines.append(f"repeat {len(data)} [feed (repcount - 1 + {data[0]})]")
            else:
                for byte in data:
                    lines.append(f"c%=FNclcrc16(c%,{byte})" if basic else f"feed {byte}")
            lines.extend(["PRINT ;c%"] if basic else ["print :hi", "print :lo"])
            expected.extend([value] if basic else [value >> 8, value & 255])
            if not basic:
                lines.append("end")
    if basic:
        lines.append("END")
    else:
        lines.extend(demo_main + procedures)
    app = directory / f"checks.{suffix}"
    app.write_text("\n".join(lines) + "\n")
    return app, expected


def check(label, cmd, expected, work, env=None):
    output = run(cmd, work, env=env)
    actual = output.decode("ascii").replace("\r\n", "\n").splitlines()
    if actual != [str(value) for value in expected]:
        raise RuntimeError(f"{label}: unexpected output {output!r}")
    print(f"PASS {label}", flush=True)


def numbered_basic(program, directory):
    source = program.read_text() + (SDK / "bindings/basic/interpreter.bas").read_text()
    numbered = directory / "numbered.bas"
    numbered.write_text("".join(f"{i} {s}\n" for i, s in enumerate(source.splitlines(), 1)))
    return numbered


def qualify(language, source, options, work):
    checkout_dir = checkout(language, source, work)
    directory = work / language
    directory.mkdir()
    app, expected = corpus(language, directory)
    cc = options.cc
    basic_errors = SDK / "tests/basic/type-errors.bas"
    logo_error = SDK / "tests/logo/type-error.lgo"
    rich_logo_error = "doesn't like bad as input"
    if language == "logo":
        build = directory / "build"
        run(["cmake", "-S", checkout_dir, "-B", build, "-DBUILD_FOR_HOST=ON",
             f"-DCMAKE_C_COMPILER={cc}", f"-DCRISPLIB_ROOT={SDK}"], work)
        run(["cmake", "--build", build, "--target", "logo", "logoc", "--parallel", "4"], work)
        check("Logo native interpreter", [build / "logo", app], expected, directory)
        run([build / "logo", logo_error], directory, reject=rich_logo_error)
    else:
        basic_cli = ["node", checkout_dir / "bin/crispbasic.mjs", "compile"]
        run([*basic_cli, app, "--emit-c", "-o", directory / "no-feature.c"],
            directory, reject="undefined FNclcrc16")
        if options.basic_native:
            shim = directory / "libclbasic.so"
            extra = ["-DCL_BBCSDL_CLANG_DISPATCH"] if options.clang_dispatch else []
            run([cc, "-std=c99", "-fPIC", "-shared", *extra, *INCLUDES,
                 SDK / "bindings/basic/interpreter.c", CORE, "-o", shim], directory)
            for program, wanted in [(app, expected), (basic_errors, [6, 6, -1, -1])]:
                check("BBCSDL native interpreter " + program.name,
                      [options.basic_native, numbered_basic(program, directory)], wanted,
                      directory, env=dict(os.environ, LD_PRELOAD=str(shim)))
    generated = directory / "app.c"

    def emit(dialect, target="native", program=app):
        if language == "logo":
            run([build / "logoc", "--target", dialect, program, "-o", generated], directory)
        else:
            profile = ["--numeric-profile", "portable-integer"] if dialect == "c89" else []
            run([*basic_cli, program, "--target", target, *profile, "--emit-c", "--allow-crisplib-crc16",
                 "-o", generated], directory)

    for dialect in ("c99", "c89"):
        emit(dialect)
        binary = directory / "native"
        flags = [cc, f"-std={dialect}", "-pedantic-errors", *INCLUDES, generated]
        run([*flags, "-lm", "-o", binary], directory, reject="cl_crc16_byte")
        run([*flags, CORE, "-lm", "-o", binary], directory)
        check(f"{language} {dialect} native", [binary], expected, directory)
        if language == "logo":
            emit(dialect, program=logo_error)
            run([*flags, CORE, "-lm", "-o", binary], directory)
            error = rich_logo_error if dialect == "c99" else "expected a compact integer"
            run([binary], directory, reject=error)
        elif dialect == "c99":
            emit(dialect, program=basic_errors)
            run([*flags, CORE, "-lm", "-o", binary], directory)
            check("BASIC rich type error and argument order", [binary], [6, 6, -1, -1], directory)
        else:
            bad = directory / "bad.bas"
            bad.write_text('PRINT ;FNclcrc16("x",42)\n')
            run([*basic_cli, bad, "--numeric-profile", "portable-integer",
                 "--emit-c", "--allow-crisplib-crc16", "-o", generated],
                directory, reject="outside the compact integer subset")

    if options.emcc:
        emit("c99", "wasm32-wasi")
        wasm = directory / "application.wasm"
        run([options.emcc, "-std=c99", "-O2", "-sSTANDALONE_WASM=1", "-sSUPPORT_LONGJMP=wasm",
             "-sALLOW_MEMORY_GROWTH=0", "-sINITIAL_MEMORY=2097152", "-sSTACK_SIZE=262144",
             *INCLUDES, generated, CORE, "-lm", "-o", wasm], directory)
        check(f"{language} rich application Node/WASI",
              ["node", "--no-warnings", SDK / "tests/basic/run-wasi.mjs", wasm], expected, directory)

    if options.ack_sdk:
        ack = options.ack_sdk
        for model, runner, target in [
            ("em22", ack / "lib/ack/em_int", "em22"),
            ("em44", ack / "lib/ack/em_int", "em44"),
            ("linux386", options.i386_runner, "native"),
            ("cpm", options.cpm_runner, "cpm8080"),
        ]:
            if not runner:
                continue
            emit("c89", target)
            image = directory / (model + (".com" if model == "cpm" else ".out"))
            run([ack / "bin/ack", f"-m{model}", "-.c", *INCLUDES, "-o", image,
                 generated, CORE], directory, env=dict(os.environ, ACKDIR=str(ack)))
            check(f"{language} compact ACK {model}", [runner, image], expected, directory)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for flag in ("basic", "logo", "basic-native", "ack-sdk", "i386-runner", "cpm-runner", "emcc"):
        parser.add_argument(f"--{flag}", type=lambda value: Path(value).resolve())
    parser.add_argument("--cc", default=os.environ.get("CC", "clang"))
    parser.add_argument("--clang-dispatch", action="store_true",
                        help="the supplied BBCSDL interpreter was built with Clang")
    opts = parser.parse_args()
    if not (opts.basic or opts.logo):
        parser.error("supply --basic and/or --logo with a local Git checkout")
    if opts.basic_native and (not opts.basic or platform.system() != "Linux" or platform.machine() != "x86_64"):
        parser.error("--basic-native needs --basic and Linux x86-64")
    if (opts.i386_runner or opts.cpm_runner) and not opts.ack_sdk:
        parser.error("native ACK replay requires --ack-sdk")
    with tempfile.TemporaryDirectory(prefix="crisplib-basic-logo-") as temporary:
        for language in PINS:
            source = getattr(opts, language)
            if source:
                qualify(language, source, opts, Path(temporary))
                suffix = 'bas' if language == 'basic' else 'lgo'
                fixture = SDK / 'tests' / language / ('crc16.' + suffix)
                success('crisp.crc16', 'crisp' + language, CORE, fixture, __file__)


if __name__ == "__main__":
    main()
