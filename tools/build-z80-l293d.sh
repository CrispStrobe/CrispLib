#!/bin/sh
# SPDX-License-Identifier: MIT
set -eu

if [ "$#" -ne 1 ]; then
    echo "Usage: $0 OUTPUT_DIRECTORY" >&2
    exit 2
fi
: "${ACK:?Set ACK to the CP/M-capable ACK executable}"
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
if [ "$mode" != logo ]; then
    : "${CRISPBASIC:?Set CRISPBASIC to the CrispBASIC CLI}"
fi
if [ "$mode" != crispbasic ]; then
    : "${LOGOC:?Set LOGOC to the compact Logo compiler with Circuit enabled}"
fi
if [ "$mode" = all ]; then
    : "${COWGOL_SOURCE:?Set COWGOL_SOURCE to the Cowgol checkout}"
elif [ "$mode" = crispbasic ]; then
    CRISPBASIC_PROGRAM=$(CDPATH= cd -- "$(dirname -- "$CRISPBASIC_PROGRAM")" && pwd)/$(basename -- "$CRISPBASIC_PROGRAM")
fi
lib=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
examples=$lib/examples/circuit/z80-l293d
port=$lib/c/ports/z80-latch
core=$lib/c/core
mkdir -p "$1"
cd "$1"
out=$(pwd)
work=$(mktemp -d "$out/z80-l293d-build.XXXXXXXX")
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

cp "$examples/motor.lgo" motor.lgo
"$LOGOC" --target c89 motor.lgo -o logo.c
if [ "$mode" = all ]; then
    cpm_circuit -.bas "$examples/motor-ack.bas" "$lib/bindings/ack/l293d_basic.c" -o "$out/ack-basic.com"
    cpm_circuit -.p "$examples/motor.p" -o "$out/pascal.com"
    "$CRISPBASIC" compile "$examples/motor.bas" --target cpm8080 \
        --allow-crisplib-circuit --crisplib-circuit-api "$lib/bindings/circuit/basic-native.json" --emit-c -o crispbasic.c
fi
mkdir provider
cd provider
cpm_circuit -c
if [ "$mode" = all ]; then
    set --
    for file in ./*.o; do
        set -- "$@" --link "$file"
    done
    python3 "$COWGOL_SOURCE/scripts/build-em.py" --model em22 --target cpm --ack "$ACK" -O \
        -I "$lib/bindings/cowgol/em22" "$@" -o "$out/cowgol.com" "$examples/motor.cow"
    consumers="crispbasic logo"
else
    consumers=logo
fi

cd "$work"
for consumer in $consumers; do
    set --
    if [ "$consumer" = crispbasic ]; then
        set -- "$core/circuit_api.c"
    fi
    "$ACK" -mcpm -O -ansi -Dmain=crisp_program_main -I"$lib" -I"$lib/include" \
        "$consumer.c" "$@" "$lib/examples/circuit/z80-spi/cpm-example-stack.s" provider/*.o -o "$out/$consumer.com"
done
