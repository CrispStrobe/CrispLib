#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Build a self-contained ES module for Brickwright's JavaScript and Skulpt workers."""
import argparse
import base64
import json
import os
from pathlib import Path
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[1]
BINDINGS = ROOT / "bindings/brickwright"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path, help="output ES module (.js or .mjs)")
    parser.add_argument("--cc", default=os.environ.get("WASM_CC", "clang"))
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as temp:
        def compile_module(name, linker_options):
            wasm = Path(temp) / (name + ".wasm")
            subprocess.run([args.cc, "--target=wasm32", "-std=c89", "-pedantic-errors",
                            "-Oz", "-ffreestanding", "-nostdlib", "-I", str(ROOT / "include"),
                            "-Wl,--no-entry,--strip-all," + linker_options,
                            str(ROOT / "c/core" / (name + ".c")), "-o", str(wasm)], check=True)
            return base64.b64encode(wasm.read_bytes()).decode("ascii")

        bcd = compile_module("bcd_decode", "--export=crisp_bcd_decode,-z,stack-size=0")
        crc = compile_module("crc16", "--export=cl_crc16_byte,-z,stack-size=0")
        crc8 = compile_module("crc8", "--export=crisp_crc8_update,-z,stack-size=0")
        calendar = compile_module("calendar", "--export=cl_calendar_days,--export=cl_date_valid,-z,stack-size=0")
        ceildiv = compile_module("ceildiv", "--export=cl_ceildiv,-z,stack-size=0")
        isqrt = compile_module("isqrt", "--export=cl_isqrt,-z,stack-size=0")
        gcd = compile_module("gcd", "--export=crisp_gcd,-z,stack-size=0")
        popcount16 = compile_module("popcount16", "--export=crisp_popcount16,-z,stack-size=0")
        q8 = compile_module("q8", "--export=cl_q8_mul_sat,-z,stack-size=0")
        prng = compile_module("prng", "--export=cl_prng_next,-z,stack-size=0")
        search = compile_module("search", "--export=cl_i16_lower_bound,--export=__heap_base,"
                                "--max-memory=131072,-z,stack-size=1024")

        ini = compile_module("ini", "--export=cl_ini_lookup,--export=__heap_base,"
                             "--max-memory=65536,-z,stack-size=2048")
        json_tokens = compile_module("json", "--export=cl_json_tokens,--export=cl_json_token_field,--export=__heap_base,"
                                     "--max-memory=65536,-z,stack-size=1024")
        base64_decoder = compile_module("base64", "--export=cl_base64_decode,--export=__heap_base,"
                                        "--max-memory=131072,-z,stack-size=1024")
        base64_encoder = compile_module("base64_encode", "--export=cl_base64_encode,--export=__heap_base,"
                                        "--max-memory=131072,-z,stack-size=1024")
        hex_encoder = compile_module("hex_encode", "--export=cl_hex_encode,--export=__heap_base,"
                                     "--max-memory=131072,-z,stack-size=1024")
        hex_decoder = compile_module("hex", "--export=cl_hex_decode,--export=__heap_base,"
                                     "--max-memory=131072,-z,stack-size=1024")
        sort = compile_module("sort", "--export=cl_sort_i16,--export=__heap_base,"
                              "--max-memory=131072,-z,stack-size=1024")

    worker = (BINDINGS / "worker.js.in").read_text().replace("@CRC16_WASM@", crc)
    worker = worker.replace("@BCD_DECODE_WASM@", bcd)
    worker = worker.replace("@CRC8_WASM@", crc8)
    worker = worker.replace("@POPCOUNT16_WASM@", popcount16)
    worker = worker.replace("@CEILDIV_WASM@", ceildiv)
    worker = worker.replace("@ISQRT_WASM@", isqrt)
    worker = worker.replace("@PRNG_WASM@", prng).replace("@Q8_WASM@", q8).replace("@CALENDAR_WASM@", calendar).replace("@GCD_WASM@", gcd)
    search_binding = (BINDINGS / "search.js.in").read_text().replace("@SEARCH_WASM@", search)
    worker = worker.replace("@SEARCH_BINDING@", search_binding)
    sort_binding = (BINDINGS / "sort.js.in").read_text().replace("@SORT_WASM@", sort)
    worker = worker.replace("@SORT_BINDING@", sort_binding)
    hex_binding = (BINDINGS / "hex.js.in").read_text().replace("@HEX_WASM@", hex_decoder)
    worker = worker.replace("@HEX_BINDING@", hex_binding)
    hex_encode_binding = (BINDINGS / "hex_encode.js.in").read_text().replace("@HEX_ENCODE_WASM@", hex_encoder)
    worker = worker.replace("@HEX_ENCODE_BINDING@", hex_encode_binding)
    base64_binding = (BINDINGS / "base64.js.in").read_text().replace("@BASE64_WASM@", base64_decoder)
    worker = worker.replace("@BASE64_BINDING@", base64_binding)
    encode_binding = (BINDINGS / "base64_encode.js.in").read_text().replace("@BASE64_ENCODE_WASM@", base64_encoder)
    worker = worker.replace("@BASE64_ENCODE_BINDING@", encode_binding)
    json_binding = (BINDINGS / "json.js.in").read_text().replace("@JSON_WASM@", json_tokens)
    worker = worker.replace("@JSON_BINDING@", json_binding)
    ini_binding = (BINDINGS / "ini.js.in").read_text().replace("@INI_WASM@", ini)
    worker = worker.replace("@INI_BINDING@", ini_binding)
    skulpt = ""
    for name in ("_crisplib.js", "crisplib.py"):
        key = json.dumps("src/lib/" + name)
        source = json.dumps((BINDINGS / name).read_text())
        skulpt += f"Sk.builtinFiles.files[{key}] = {source};\n"
    # Skulpt resolves a JS builtin before its Python source fallback. Register
    # the same source under both names so importing crisplib needs a single load.
    skulpt += 'Sk.builtinFiles.files["src/lib/crisplib.js"] = Sk.builtinFiles.files["src/lib/_crisplib.js"];\n'
    args.output.write_text(
        "// Generated by CrispLib tools/build-worker-sdk.py. SPDX-License-Identifier: MIT\n"
        + "/*\n" + (ROOT / "LICENSE").read_text() + "*/\n"
        + "/*! @license jsmn, MIT\n" + (ROOT / "vendor/jsmn/LICENSE").read_text() + "*/\n"
        + "/*! @license inih, BSD-3-Clause\n" + (ROOT / "vendor/inih/LICENSE.txt").read_text() + "*/\n"
        + "export const CRISPLIB_WORKER_SOURCE = " + json.dumps(worker) + ";\n"
        + "export const CRISPLIB_SKULPT_SOURCE = " + json.dumps(skulpt) + ";\n"
    )


if __name__ == "__main__":
    main()
