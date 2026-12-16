#!/bin/sh
# SPDX-License-Identifier: MIT
set -eu

if [ "$#" -ne 1 ]; then
    echo "Usage: $0 OUTPUT_DIRECTORY" >&2
    exit 2
fi
# CRISPLIB_LOGO_ONLY=1 builds the stock Logo lesson with only its toolchain.
mode=all
if [ -n "${CRISPBASIC_PROGRAM:-}" ]; then
    if [ "${CRISPLIB_LOGO_ONLY:-0}" = 1 ]; then
        echo 'CRISPLIB_LOGO_ONLY and CRISPBASIC_PROGRAM cannot be used together.' >&2
        exit 2
    fi
    mode=crispbasic
elif [ "${CRISPLIB_LOGO_ONLY:-0}" = 1 ]; then
    mode=logo
fi
if [ "$mode" != crispbasic ]; then
    : "${LOGOC:?Set LOGOC to the compact Logo compiler with Circuit enabled}"
fi
if [ "$mode" = all ]; then
    : "${COWGOL_SOURCE:?Set COWGOL_SOURCE to the Cowgol checkout}"
elif [ "$mode" = crispbasic ]; then
    CRISPBASIC_PROGRAM=$(CDPATH= cd -- "$(dirname -- "$CRISPBASIC_PROGRAM")" && pwd)/$(basename -- "$CRISPBASIC_PROGRAM")
fi
: "${MOS_EATER_CLANG:?Set MOS_EATER_CLANG to the LLVM-MOS Eater compiler}"

lib=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
examples=$lib/examples/circuit
source=$examples/via-l293d
port=$lib/c/ports/w65c22
core=$lib/c/core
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
case "$mode" in
    all) languages="crispbasic logo cowgol" ;;
    *) languages=$mode ;;
esac
if [ "$mode" != logo ]; then
    crispbasic=${CRISPBASIC:-${CRISPBASIC_SOURCE:?Set CRISPBASIC to the CrispBASIC CLI}/bin/crispbasic.mjs}
    "$crispbasic" compile "${CRISPBASIC_PROGRAM:-$source/motor.bas}" --target eater6502 \
        --allow-crisplib-circuit --crisplib-circuit-api "$lib/bindings/circuit/basic-native.json" --emit-c -o crispbasic.c
fi
if [ "$mode" = all ]; then
    : "${ACK:?Set ACK to the eater65c02-capable ACK executable}"
    ack_via "$@" -.bas "$source/motor-ack.bas" "$port/ack-basic.c" \
        "$examples/via-ack-basic-console.c" "$lib/bindings/ack/l293d_basic.c" -o "$out/ack-basic.rom"
    ack_via "$@" -.p "$source/motor.p" -o "$out/pascal.rom"
    python3 "$COWGOL_SOURCE/scripts/compile.py" "$source/motor.cow" \
        --bootstrap-cc "$host_cc" --cc "$host_cc" --profile embedded-console \
        --ram-size 1024 --emit c -I "$lib/bindings/cowgol/cgen" -o cowgol.c
fi

if [ "$mode" != crispbasic ]; then
    cp "$source/motor.lgo" motor.lgo
    "$LOGOC" --target c89 motor.lgo -o logo.c
fi

for language in $languages; do
    "$MOS_EATER_CLANG" -Os -I"$lib" -I"$lib/include" -Dmain=crisp_via_program \
        -c "$language.c" -o "$language.o"
    "$MOS_EATER_CLANG" -Os "$@" "$language.o" "$examples/via-main.c" \
        "$examples/via-llvm-mos-console.c" "$port/circuit.c" "$core/gpio.c" \
        "$core/l293d_circuit.c" "$core/circuit_api.c" -o "$out/$language.rom"
done
