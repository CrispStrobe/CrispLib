#!/bin/sh
# SPDX-License-Identifier: MIT
set -eu

if [ "$#" -ne 1 ]; then
    echo "Usage: $0 OUTPUT_DIRECTORY" >&2
    exit 2
fi
: "${ACK:?Set ACK to the CP/M-capable ACK executable}"
# Select the toolchain for the requested firmware.
case "${CRISPLIB_LOGO_ONLY:-0}:${CRISPLIB_COWGOL_ONLY:-0}:${CRISPLIB_ACK_ONLY:-0}" in
    0:0:0) mode=all ;;
    1:0:0) mode=logo ;;
    0:1:0) mode=cowgol ;;
    0:0:1) mode=ack ;;
    *)
        echo 'Select at most one of CRISPLIB_LOGO_ONLY=1, CRISPLIB_COWGOL_ONLY=1, and CRISPLIB_ACK_ONLY=1.' >&2
        exit 2
        ;;
esac
if [ -n "${CRISPBASIC_PROGRAM:-}" ]; then
    if [ "$mode" != all ]; then
        echo 'CRISPBASIC_PROGRAM can only be used with the CrispBASIC compiler.' >&2
        exit 2
    fi
    mode=crispbasic
    CRISPBASIC_PROGRAM=$(CDPATH= cd -- "$(dirname -- "$CRISPBASIC_PROGRAM")" && pwd)/$(basename -- "$CRISPBASIC_PROGRAM")
fi
case "$mode" in
    all|crispbasic) : "${CRISPBASIC:?Set CRISPBASIC to the CrispBASIC CLI}" ;;
esac
case "$mode" in
    all|logo) : "${LOGOC:?Set LOGOC to the compact Logo compiler with Circuit enabled}" ;;
esac
case "$mode" in
    all|cowgol) : "${COWGOL_SOURCE:?Set COWGOL_SOURCE to the Cowgol checkout}" ;;
esac
lib=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
examples=$lib/examples/circuit/z80-l293d
port=$lib/c/ports/z80-latch
core=$lib/c/core
mkdir -p "$1"
cd "$1"
out=$(pwd)
work=$(mktemp -d "$out/z80-l293d-build.XXXXXXXX")
trap 'rm -rf "$work"' EXIT
cd "$work"

cpm_circuit() {
    "$ACK" -mcpm -O -I"$lib/include" "$@" "$port/circuit.c" \
        "$port/l293d.c" "$port/i80.s" "$core/gpio.c"
}

if [ -n "${CRISPBASIC_PROGRAM:-}" ]; then
    "$CRISPBASIC" compile "$CRISPBASIC_PROGRAM" --target cpm8080 \
        --allow-crisplib-circuit --crisplib-circuit-api "$lib/bindings/circuit/basic-native.json" --emit-c -o crispbasic.c
    cpm_circuit -ansi -Dmain=crisp_program_main crispbasic.c "$core/circuit_api.c" \
        "$lib/examples/circuit/z80-spi/cpm-example-stack.s" -o "$out/crispbasic.com"
    exit 0
fi

if [ "$mode" = all ] || [ "$mode" = logo ]; then
    cp "$examples/motor.lgo" motor.lgo
    "$LOGOC" --target c89 motor.lgo -o logo.c
fi
if [ "$mode" = all ] || [ "$mode" = ack ]; then
    cp "$examples/motor-ack.bas" lesson.bas
    # ACK embeds this source name in its Pascal diagnostics.
    cp "$examples/motor.p" lesson.p
    cpm_circuit -.bas lesson.bas "$lib/bindings/ack/l293d_basic.c" -o "$out/ack-basic.com"
    cpm_circuit -.p lesson.p -o "$out/pascal.com"
fi
[ "$mode" != ack ] || exit 0
if [ "$mode" = all ]; then
    "$CRISPBASIC" compile "$examples/motor.bas" --target cpm8080 \
        --allow-crisplib-circuit --crisplib-circuit-api "$lib/bindings/circuit/basic-native.json" --emit-c -o crispbasic.c
fi
mkdir provider
cd provider
cpm_circuit -c
if [ "$mode" = all ] || [ "$mode" = cowgol ]; then
    set --
    for file in ./*.o; do
        set -- "$@" --link "$file"
    done
    python3 "$COWGOL_SOURCE/scripts/build-em.py" --model em22 --target cpm --ack "$ACK" -O \
        -I "$lib/bindings/cowgol/em22" "$@" -o "$out/cowgol.com" "$examples/motor.cow"
fi
case "$mode" in
    all) consumers="crispbasic logo" ;;
    logo) consumers=logo ;;
    cowgol) exit 0 ;;
esac

cd "$work"
for consumer in $consumers; do
    set --
    if [ "$consumer" = crispbasic ]; then
        set -- "$core/circuit_api.c"
    fi
    "$ACK" -mcpm -O -ansi -Dmain=crisp_program_main -I"$lib" -I"$lib/include" \
        "$consumer.c" "$@" "$lib/examples/circuit/z80-spi/cpm-example-stack.s" provider/*.o -o "$out/$consumer.com"
done
