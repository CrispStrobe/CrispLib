#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Run the installed Base64 encoder through the BASIC and Logo language entry points."""
from pathlib import Path
import csv
import runpy

decoder = runpy.run_path(str(Path(__file__).with_name("test-base64-basic-logo.py")))
SDK = decoder["SDK"]
FIXTURES = {"basic": SDK / "tests/base64_encode-basic/encode.bas",
            "logo": SDK / "tests/base64_encode-logo/encode.lgo"}


def programs(language, combined):
    basic = language == "basic"
    fixture = FIXTURES[language]
    if combined:
        _, _, expected = next(decoder["programs"](language, True))
        yield "combined", fixture.with_name("combined" + fixture.suffix).read_text(), expected
        return
    yield "example", fixture.read_text(), [0, 0, 0, 0, 0, -2, 4, 65, 80, 43, 65, -3, -2, -4, -4]

    if basic:
        limits = ("10 FOR i%=0 TO 92:r%=FNclb64eput(i%,255):NEXT\n"
                  "20 PRINT ;FNclb64eread(123,-1):PRINT ;FNclb64eread(124,-1):PRINT ;FNclb64eread(124,123)\n"
                  "30 FOR i%=0 TO 92:r%=FNclb64eput(i%,255):NEXT\n"
                  "40 PRINT ;FNclb64eput(93,0):PRINT ;FNclb64eread(124,-1)\n"
                  "50 PRINT ;FNclb64eput(0,256):PRINT ;FNclb64eput(-1,0):PRINT ;FNclb64eread(0,-1):END\n")
    else:
        limits = ('repeat 93 [make "r clb64eput (repcount - 1) 255]\n'
                  'print clb64eread 123 (0 - 1)\nprint clb64eread 124 (0 - 1)\nprint clb64eread 124 123\n'
                  'repeat 93 [make "r clb64eput (repcount - 1) 255]\n'
                  'print clb64eput 93 0\nprint clb64eread 124 (0 - 1)\n'
                  'print clb64eput 0 256\nprint clb64eput (0 - 1) 0\nprint clb64eread 0 (0 - 1)\n')
    yield "limits", limits, [-2, 124, 47, -4, -4, -1, 0, 0]

    def call(name, a, b):
        if basic:
            return f"FNclb64e{name}({a},{b})"
        arg = lambda n: str(n) if n >= 0 else f"(0 - {-n})"
        return f"clb64e{name} {arg(a)} {arg(b)}"

    with (SDK / "tests/vectors/base64_encode.tsv").open() as stream:
        for row in csv.DictReader(stream, delimiter="\t"):
            raw = bytes.fromhex(row["source_hex"])
            encoded = bytes.fromhex(row["output_hex"])
            capacity, status = int(row["capacity"]), int(row["status"])
            put = "r%=" if basic else 'make "r '
            read = "PRINT ;" if basic else "print "
            lines = [put + call("put", i, b) for i, b in enumerate(raw)] or [put + call("put", -1, 0)]
            lines.extend(read + call("read", capacity, field) for field in [-1, *range(len(encoded))])
            expected = [-status] if status else [len(encoded), *encoded]
            if basic:
                lines = [f"{n*10} {line}" for n, line in enumerate([*lines, "END"], 1)]
            yield row["name"], "\n".join(lines) + "\n", expected


def source(language, caller, mode, combined):
    if combined:
        caller = decoder["source"](language, caller, mode, True)
    if language == "basic" and mode == "interpreter":
        lines = (caller + (SDK / "bindings/basic/base64_encode-interpreter.bas").read_text()).splitlines(True)
        caller = "".join(sorted(lines, key=lambda line: int(line.split()[0])))
    return caller


if __name__ == "__main__":
    decoder["main"](module="base64_encode", fixtures=FIXTURES, cases_for=programs, prepare=source,
                    dependencies=["base64", *decoder["PREVIOUS"]], missing_symbol="cl_base64_encode",
                    receipt_key="crisplibBase64EncodeInputs", put_name="clb64eput", replay=__file__)
