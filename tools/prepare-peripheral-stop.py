#!/usr/bin/env python3
"""Repeat a device example while leaving its fault exits intact."""
# SPDX-License-Identifier: MIT
import argparse
from pathlib import Path
import re

PARTS = ("pcf8574", "ds3231", "mcp3008", "bh1750", "as5600", "ssd1306", "bmp280", "servo")


def replace_once(text, pattern, replacement):
    result, count = re.subn(pattern, replacement, text, flags=re.MULTILINE)
    if count != 1:
        raise ValueError(f"expected exactly one match for {pattern}, found {count}")
    return result


def repeat_lesson(source, suffix):
    if suffix.endswith(".bas"):
        # The next numbered statements are the separate fault handler.
        report = r"CALL clb(?:i2c|bus)?report\(R%\)"
        success = rf'^800 (?:PRINT ".+ OK"|R%=0(?:: {report})?)\n'
        epilogue = rf'(?:8\d0 (?:END|{report}|GOTO 940)\n)+'
        return replace_once(source, success + epilogue, "800 GOTO 10\n")
    if suffix == ".p":
        source = replace_once(source, r"^label 900(?:, (?:910|999))?;", "label 1, 900;")
        source = replace_once(source, r"^begin$", "begin\n1:")
        report = r"clreport\(0\);(?: halt;)?|sensorreport\(0\); halt;|writeln\('[A-Z0-9]+ OK'\); (?:halt;|goto 910;)"
        epilogue = r"(?:I2cOk;|BusOk;|via_(?:bus_)?report\(0\);)\n  goto 999;"
        success = rf"^  (?:{epilogue}|{report})$"
        source = replace_once(source, success, "  goto 1;")
        return re.sub(r"^(?:910|999):\n", "", source, flags=re.MULTILINE)
    if suffix == ".lgo":
        source = replace_once(source, r"^to peripheral$", "to peripheral\n  forever [")
        return replace_once(source, r'^  print "[A-Z0-9]+-OK$', "  ]")
    operation = r"(?:if Cl|Check\(Cl)[^\n]*\n"
    body = rf"(?P<body>{operation}(?:{operation}|#[^\n]*\n|\n)*)"
    success = r'(?:bw_print_text\("[A-Z0-9]+ OK"\);|print\("[A-Z0-9]+ OK"\); print_nl\(\);)'
    return replace_once(source, rf"^{body}{success}$", lambda m: "loop\n" + "".join(
        "    " + line if line.strip() else line for line in m["body"].splitlines(keepends=True)
    ) + "end loop;")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("part", choices=PARTS)
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    for suffix in (".bas", "-ack.bas", ".p", ".lgo", ".cow"):
        name = args.part + suffix
        text = (args.source / name).read_text()
        (args.output / name).write_text(repeat_lesson(text, suffix))


if __name__ == "__main__":
    main()
