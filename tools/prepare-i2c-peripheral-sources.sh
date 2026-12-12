#!/bin/sh
# SPDX-License-Identifier: MIT
set -eu

lib=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
source=$lib/examples/circuit/atmega328p/i2c-peripherals
output=$1
mkdir -p "$output"
scl=$2
sda=$3
sed -e "s/19, 18/$scl, $sda/g" -e '/^20 REM/d' \
    "$source.bas" > "$output/i2c-peripherals.bas"
for language in p cow; do
    sed "s/19, 18/$scl, $sda/g" "$source.$language" > "$output/i2c-peripherals.$language"
done
sed "s/19 18/$scl $sda/g" "$source.lgo" > "$output/i2c-peripherals.lgo"

# The native ACK BASIC runtimes pass a string descriptor directly.
sed -e '/^11 REM/d' -e "s/SCL%=19: SDA%=18/SCL%=$scl: SDA%=$sda/" \
    -e '/^150 /,/^171 /c\
150 TEXT$="CRISP": CALL clblcd16text(TEXT$,R%)\
151 IF R% <> 0 THEN 910
' -e '/^190 /,/^211 /c\
190 TEXT$="OK": CALL clblcd16text(TEXT$,R%)\
191 IF R% <> 0 THEN 910
' "$source-ack.bas" > "$output/i2c-peripherals-ack.bas"
