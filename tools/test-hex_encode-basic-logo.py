#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Exercise lowercase hexadecimal encoding in the installed BASIC and Logo frontends."""
import csv
from pathlib import Path
import runpy

runner = runpy.run_path(str(Path(__file__).with_name("test-base64-basic-logo.py")))
SDK = runner["SDK"]
FIXTURES = {language: SDK / f"tests/hex_encode-{language}/encode.{ext}"
            for language, ext in (("basic", "bas"), ("logo", "lgo"))}


def programs(language, combined):
    fixture = FIXTURES[language]
    if combined:
        yield "combined", fixture.with_name("combined" + fixture.suffix).read_text(), [2, 97, 102, 175]
        return
    yield "example", fixture.read_text(), [0, 0, 0, 0, 0, -2, 6, 48, 48, 102, 102, 56, 48, -3, -2, -4, -4]

    basic = language == "basic"
    if basic:
        limits = ("10 FOR i%=0 TO 62:r%=FNclhexeput(i%,255):NEXT\n"
                  "20 PRINT ;FNclhexeread(125,-1):PRINT ;FNclhexeread(126,-1):PRINT ;FNclhexeread(126,125)\n"
                  "30 FOR i%=0 TO 62:r%=FNclhexeput(i%,255):NEXT\n"
                  "40 PRINT ;FNclhexeput(63,0):PRINT ;FNclhexeread(126,-1)\n"
                  "50 PRINT ;FNclhexeput(0,256):PRINT ;FNclhexeput(-1,0):PRINT ;FNclhexeread(0,-1):END\n")
    else:
        limits = ('repeat 63 [make "r clhexeput (repcount - 1) 255]\n'
                  'print clhexeread 125 (0 - 1)\nprint clhexeread 126 (0 - 1)\nprint clhexeread 126 125\n'
                  'repeat 63 [make "r clhexeput (repcount - 1) 255]\n'
                  'print clhexeput 63 0\nprint clhexeread 126 (0 - 1)\n'
                  'print clhexeput 0 256\nprint clhexeput (0 - 1) 0\nprint clhexeread 0 (0 - 1)\n')
    yield "limits", limits, [-2, 126, 102, -4, -4, -1, 0, 0]

    def call(op, a, b):
        if basic:
            return f"FNclhexe{op}({a},{b})"
        def argument(n):
            return str(n) if n >= 0 else f"(0 - {-n})"
        return f"clhexe{op} {argument(a)} {argument(b)}"

    with (SDK / "tests/vectors/hex_encode.tsv").open() as stream:
        for row in csv.DictReader(stream, delimiter="\t"):
            raw, encoded = (bytes.fromhex(row[k]) for k in ("source_hex", "output_hex"))
            capacity, status = int(row["capacity"]), int(row["status"])
            if len(raw) > 63 or capacity > 126:
                # These are C ABI vectors; the staged frontend has its own limits above.
                continue
            put = "r%=" if basic else 'make "r '
            read = "PRINT ;" if basic else "print "
            lines = [put + call("put", i, b) for i, b in enumerate(raw)] or [put + call("put", -1, 0)]
            lines.extend(read + call("read", capacity, field) for field in [-1, *range(len(encoded))])
            if basic:
                lines = [f"{n*10} {line}" for n, line in enumerate([*lines, "END"], 1)]
            yield row["name"], "\n".join(lines) + "\n", [-status] if status else [len(encoded), *encoded]


def source(language, caller, mode, combined):
    if language == "basic":
        if combined and mode != "compiled":
            caller += (SDK / f"bindings/basic/hex-{mode}.bas").read_text()
        if mode == "interpreter":
            caller += (SDK / "bindings/basic/hex_encode-interpreter.bas").read_text()
        return "".join(sorted(caller.splitlines(True), key=lambda line: int(line.split()[0])))
    return caller


if __name__ == "__main__":
    runner["main"](module="hex_encode", fixtures=FIXTURES, cases_for=programs, prepare=source,
                   dependencies=["hex"], missing_symbol="cl_hex_encode", receipt_key="crisplibHexEncodeInputs",
                   put_name="clhexeput", replay=__file__)
