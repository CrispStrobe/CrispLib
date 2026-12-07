#!/bin/sh
# SPDX-License-Identifier: MIT
set -eu

if [ "$#" -ne 1 ]; then
    echo "Usage: $0 OUTPUT_DIRECTORY" >&2
    exit 2
fi
: "${ACK:?Set ACK to the eater65c02-capable ACK executable}"
: "${CRISPBASIC:?Set CRISPBASIC to the CrispBASIC CLI}"
: "${CRISPBASIC_SOURCE:?Set CRISPBASIC_SOURCE to the CrispBASIC checkout}"
: "${LOGOC:?Set LOGOC to the compact Logo compiler with Circuit enabled}"
: "${COWGOL_SOURCE:?Set COWGOL_SOURCE to the Cowgol checkout}"
: "${MOS_EATER_CLANG:?Set MOS_EATER_CLANG to the LLVM-MOS Eater compiler}"

lib=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
examples=$lib/examples/circuit
adapter=$lib/c/ports/w65c22
retro=$CRISPBASIC_SOURCE/compiler-platforms/retro
cl65=${CL65:-cl65}
mkdir -p "$1"
cd "$1"
out=$(pwd)
work=$(mktemp -d "$out/w65c22-build.XXXXXXXX")
cd "$work"

ack_via() {
    "$ACK" -meater65c02 "$@" -ansi -O -DCRISP_VIA_BASE=0x7ff0 -I"$lib/include" \
        "$adapter/circuit.c" "$lib/c/core/gpio.c"
}
ack_via -.bas "$examples/gpio-motor-via-ack.bas" "$adapter/ack-basic.c" \
    "$examples/via-ack-basic-console.c" -o "$out/ack-basic.rom"
ack_via -.p "$examples/gpio-motor-via.p" -o "$out/pascal.rom"

"$CRISPBASIC" compile "$examples/gpio-motor-via.bas" --target eater6502 \
    --allow-crisplib-circuit --emit-c -o basic.c
cc65_compile() {
    "$cl65" -c -t none --cpu 65c02 -O -I"$lib" -I"$lib/include" "$@"
}
cc65_compile --static-locals -Dmain=crisp_via_program basic.c -o basic.o
cp "$examples/via-main.c" "$adapter/circuit.c" "$lib/c/core/gpio.c" .
cc65_compile via-main.c circuit.c gpio.c
cp "$retro/eater6502-crt0.s" startup.s
"$cl65" -t none --cpu 65c02 -C "$retro/eater6502.cfg" startup.s \
    basic.o via-main.o circuit.o gpio.o -o "$out/crispbasic.rom"

"$LOGOC" --target c89 "$examples/gpio-motor-via.lgo" -o logo.c
"$MOS_EATER_CLANG" -Os -Dmain=crisp_via_program -c logo.c -o logo.o
"$MOS_EATER_CLANG" -Os -I"$lib/include" logo.o "$examples/via-main.c" \
    "$examples/via-llvm-mos-console.c" "$adapter/circuit.c" "$lib/c/core/gpio.c" \
    -o "$out/logo.rom"

cd "$COWGOL_SOURCE"
python3 scripts/compile-eater6502.py --assembler-provider ca65 \
    -I "$lib/bindings/cowgol/board" -I "$lib/bindings/cowgol/eater6502" \
    -o "$out/cowgol.rom" "$examples/gpio-motor-via.cow"
