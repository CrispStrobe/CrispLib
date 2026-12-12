#!/bin/sh
# SPDX-License-Identifier: MIT
set -eu

lib=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
source=$lib/examples/circuit/atmega328p/i2c-peripherals
output=$1
mkdir -p "$output"
sed -e 's/19, 18/14, 15/g' -e 's/^20 REM .*/20 REM Z80 latch board: 14 is SCL, 15 is SDA./' \
    "$source.bas" > "$output/i2c-peripherals.bas"
sed 's/19, 18/14, 15/g' "$source.p" > "$output/i2c-peripherals.p"
sed 's/19 18/14 15/g' "$source.lgo" > "$output/i2c-peripherals.lgo"
sed -e 's/19, 18/14, 15/g' -e '/include "brickwright.coh";/d' \
    -e 's/bw_print_text(/print(/g' -e '/print("I2C /a\
    print_nl();
' "$source.cow" > "$output/i2c-peripherals.cow"

# ACK BASIC on CP/M can pass a native string descriptor directly.
sed -e '/^11 REM/d' -e 's/SCL%=19: SDA%=18/SCL%=14: SDA%=15/' \
    -e '/^150 /,/^171 /c\
150 TEXT$="CRISP": CALL clblcd16text(TEXT$,R%)\
151 IF R% <> 0 THEN 910
' -e '/^190 /,/^211 /c\
190 TEXT$="OK": CALL clblcd16text(TEXT$,R%)\
191 IF R% <> 0 THEN 910
' "$source-ack.bas" > "$output/i2c-peripherals-ack.bas"
