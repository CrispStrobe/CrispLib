#!/bin/sh
# SPDX-License-Identifier: MIT
set -eu

lib=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
output=$1
"$lib/tools/prepare-i2c-peripheral-sources.sh" "$output" 14 15
sed '/^10 REM/a\
20 REM Z80 latch board: 14 is SCL, 15 is SDA.
' "$output/i2c-peripherals.bas" > "$output/z80-basic.tmp"
mv "$output/z80-basic.tmp" "$output/i2c-peripherals.bas"
sed -e '/include "brickwright.coh";/d' \
    -e 's/bw_print_text(/print(/g' -e '/print("I2C /a\
    print_nl();
' "$output/i2c-peripherals.cow" > "$output/z80-cowgol.tmp"
mv "$output/z80-cowgol.tmp" "$output/i2c-peripherals.cow"
