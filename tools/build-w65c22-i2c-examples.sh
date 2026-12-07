#!/bin/sh
# SPDX-License-Identifier: MIT
set -eu

if [ "$#" -ne 1 ]; then
    echo "Usage: $0 OUTPUT_DIRECTORY" >&2
    exit 2
fi
: "${ACK:?Set ACK to the eater65c02-capable ACK executable}"
: "${ACK_EATER_DESCR:?Set ACK_EATER_DESCR to the installed ACK eater65c02 descriptor}"
: "${CRISPBASIC:?Set CRISPBASIC to the CrispBASIC CLI}"
: "${LOGOC:?Set LOGOC to the compact Logo compiler with Circuit enabled}"
: "${COWGOL_SOURCE:?Set COWGOL_SOURCE to the Cowgol checkout}"
: "${MOS_EATER_CLANG:?Set MOS_EATER_CLANG to the LLVM-MOS Eater compiler}"

lib=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
examples=$lib/examples/circuit/via-i2c
port=$lib/c/ports/w65c22
core=$lib/c/core
mkdir -p "$1"
cd "$1"
out=$(pwd)
work=$(mktemp -d "$out/w65c22-i2c-build.XXXXXXXX")
cd "$work"

# Place the ROM image of initialized RAM after the larger I²C program.
# ACK relocates the startup copy address and rejects overlaps with this layout.
sed 's/-b7:0xF000/-b7:0xFC00/' "$ACK_EATER_DESCR" > via65c02
set -- "$port/i2c.c" "$port/i2c-circuit.c" "$core/i2c_gpio.c" "$core/i2c_peripherals.c" \
    "$core/pcf8574.c" "$core/hd44780.c"
ack_via() {
    "$ACK" -m./via65c02 -ansi -O2 -DCRISP_VIA_BASE=0x7ff0 -DCRISP_VIA_ACK_T2 -DCRISP_I2C_GPIO_CPU_PACES_PINS \
        -I"$lib/include" "$@" "$port/t2-gpascal.s"
}
ack_via -.bas -DCRISP_W65C22_I2C "$examples/peripherals-ack.bas" \
    "$lib/examples/circuit/via-ack-basic-console.c" "$port/ack-basic.c" "$@" -o "$out/ack-basic.rom"
ack_via -.p "$examples/peripherals.p" "$examples/pascal-console.c" "$@" -o "$out/pascal.rom"

"$CRISPBASIC" compile "$examples/peripherals.bas" --target eater6502 \
    --allow-crisplib-circuit --emit-c -o crispbasic.c
"$LOGOC" --target c89 "$examples/peripherals.lgo" -o logo.c
cowgol_host_cc=${COWGOL_HOST_CC:-cc}
python3 "$COWGOL_SOURCE/scripts/compile.py" "$examples/peripherals.cow" \
    --bootstrap-cc "$cowgol_host_cc" --cc "$cowgol_host_cc" --profile embedded-console \
    --ram-size 1024 --emit c -I "$lib/bindings/cowgol/cgen" -o cowgol.c
for language in crispbasic logo cowgol; do
    "$MOS_EATER_CLANG" -Os -I"$lib" -I"$lib/include" -Dmain=crisp_i2c_program \
        -c "$language.c" -o "$language.o"
    "$MOS_EATER_CLANG" -Os -I"$lib/include" "$language.o" "$examples/main.c" \
        "$lib/examples/circuit/via-llvm-mos-console.c" "$@" -o "$out/$language.rom"
done
