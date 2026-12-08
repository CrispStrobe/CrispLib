#!/bin/sh
# SPDX-License-Identifier: MIT
set -eu

if [ "$#" -ne 1 ]; then
    echo "Usage: $0 OUTPUT_DIRECTORY" >&2
    exit 2
fi
: "${ACK:?Set ACK to the eater65c02-capable ACK executable}"
: "${CRISPBASIC_SOURCE:?Set CRISPBASIC_SOURCE to the CrispBASIC checkout}"
: "${LOGOC:?Set LOGOC to the compact Logo compiler with Circuit enabled}"
: "${COWGOL_SOURCE:?Set COWGOL_SOURCE to the Cowgol checkout}"
: "${MOS_EATER_CLANG:?Set MOS_EATER_CLANG to the LLVM-MOS Eater compiler}"

lib=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
examples=$lib/examples/circuit
source=$examples/via-l293d
port=$lib/c/ports/w65c22
core=$lib/c/core
crispbasic=${CRISPBASIC:-$CRISPBASIC_SOURCE/bin/crispbasic.mjs}
host_cc=${COWGOL_HOST_CC:-cc}
mkdir -p "$1"
out=$(CDPATH= cd -- "$1" && pwd)
work=$(mktemp -d "$out/w65c22-l293d.XXXXXXXX")
cd "$work"

set -- -DCRISP_W65C22_L293D -DCRISP_L293D_PIN_FIRST=8 -DCRISP_L293D_PIN_LAST=15 -I"$lib/include"
ack_via() {
    # ACK's generated poll loop takes more cycles per attempt than LLVM-MOS.
    "$ACK" -meater65c02 -ansi -O -DCRISP_VIA_BASE=0x7ff0 -DCRISP_VIA_T1_POLLS=32 "$@" \
        "$port/circuit.c" "$core/gpio.c" "$core/l293d_circuit.c"
}
ack_via "$@" -.bas "$source/motor-ack.bas" "$port/ack-basic.c" \
    "$examples/via-ack-basic-console.c" "$lib/bindings/ack/l293d_basic.c" -o "$out/ack-basic.rom"
ack_via "$@" -.p "$source/motor.p" -o "$out/pascal.rom"

"$crispbasic" compile "$source/motor.bas" --target eater6502 \
    --allow-crisplib-circuit --crisplib-circuit-api "$lib/bindings/circuit/basic-native.json" --emit-c -o crispbasic.c
"$LOGOC" --target c89 "$source/motor.lgo" -o logo.c
python3 "$COWGOL_SOURCE/scripts/compile.py" "$source/motor.cow" \
    --bootstrap-cc "$host_cc" --cc "$host_cc" --profile embedded-console \
    --ram-size 1024 --emit c -I "$lib/bindings/cowgol/cgen" -o cowgol.c

for language in crispbasic logo cowgol; do
    "$MOS_EATER_CLANG" -Os -I"$lib" -I"$lib/include" -Dmain=crisp_via_program \
        -c "$language.c" -o "$language.o"
    "$MOS_EATER_CLANG" -Os "$@" "$language.o" "$examples/via-main.c" \
        "$examples/via-llvm-mos-console.c" "$port/circuit.c" "$core/gpio.c" \
        "$core/l293d_circuit.c" "$core/circuit_api.c" -o "$out/$language.rom"
done
