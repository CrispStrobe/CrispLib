#!/bin/sh
# SPDX-License-Identifier: MIT
set -eu

if [ "$#" -ne 1 ]; then
    echo "Usage: $0 OUTPUT_DIRECTORY" >&2
    exit 2
fi
if [ -z "${ACKDIR:-}" ] && [ -z "${CRISPBASIC:-}" ] && [ -z "${COWGOL_SOURCE:-}" ] && [ -z "${LOGOC:-}" ]; then
    echo 'Set ACKDIR, CRISPBASIC, COWGOL_SOURCE, or LOGOC to select at least one toolchain.' >&2
    exit 2
fi
lib=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
example=$lib/examples/circuit/stc89
mkdir -p "$1"
out=$(CDPATH= cd -- "$1" && pwd)
work=$(mktemp -d "$out/stc89-build.XXXXXXXX")
trap 'rm -rf "$work"' EXIT
cd "$work"

if [ -n "${ACKDIR:-}" ]; then
    ack="${ACK:-$ACKDIR/bin/ack}"
    "$ack" -mstc89 -O -ansi -I"$lib/include" -DCRISP_L293D_PIN_LAST=7 -c \
        "$lib/c/ports/stc89/gpio-circuit.c" "$lib/c/core/gpio.c" \
        "$lib/c/core/l293d_circuit.c" "$lib/c/core/circuit_api.c"
    "$ack" -mstc89 -O -ansi -I"$lib/include" -c "$lib/bindings/ack/circuit_basic.c"
    mkdir -p "$out/ack-basic"
    for program in named-button-led l293d; do
        cp "$example/$program.p" "$example/$program-ack.bas" .
        "$ack" -mstc89 -O -o "$out/$program.ihx" "$program.p" \
            gpio-circuit.o gpio.o l293d_circuit.o circuit_api.o
        "$ack" -mstc89 -O -o "$out/ack-basic/$program.ihx" "$program-ack.bas" \
            gpio-circuit.o gpio.o l293d_circuit.o circuit_api.o circuit_basic.o
    done
fi

if [ -n "${CRISPBASIC:-}${COWGOL_SOURCE:-}${LOGOC:-}" ]; then
    sdcc=${SDCC:-sdcc}
    # SDCC links the whole translation unit. Keep the published functions used
    # by these two fixtures so the unrelated devices stay out of 8 KiB flash.
    awk '
        /^#include/ { print }
        /^int cl(gpio(inputpullup|output|read|write)|buttondebounce|delayms|motor(begin|forward|reverse|coast|brake))\(/ { keep=1; count++ }
        keep { print }
        /^}/ { keep=0 }
        END { if (count != 11 || keep) exit 1 }
    ' "$lib/c/core/circuit_api.c" > provider-api.c
fi

compile_sdcc_provider() {
    model=$1
    for source in "$lib/c/ports/stc89/gpio-circuit.c" "$lib/c/core/gpio.c" \
        "$lib/c/core/l293d_circuit.c" provider-api.c; do
        "$sdcc" -mmcs51 "--model-$model" --stack-auto --std-c99 --opt-code-size \
            -DCRISP_L293D_PIN_LAST=7 -I"$lib/include" -c "$source"
    done
}

if [ -n "${CRISPBASIC:-}" ]; then
    mkdir -p "$out/crispbasic"
    compile_sdcc_provider small
    for program in named-button-led l293d; do
        "$CRISPBASIC" compile "$example/$program.bas" --target stc89c52rc \
            --allow-crisplib-circuit --crisplib-circuit-api "$lib/bindings/circuit/basic-native.json" \
            --emit-c -o "$program.c"
        # The compact compiler's default bench clock is 11.0592 MHz. Our
        # 22.1184 MHz bench needs a reload of 250 instead of 253 for 9600 baud.
        sed -e 's/TH1 = 0xfd;/TH1 = 0xfa;/' -e 's/TL1 = 0xfd;/TL1 = 0xfa;/' "$program.c" > program.c
        "$sdcc" -mmcs51 --model-small --stack-auto --std-c99 --opt-code-size \
            --iram-size 256 --xram-size 256 --code-size 8192 -I"$lib/include" \
            program.c gpio-circuit.rel gpio.rel l293d_circuit.rel provider-api.rel \
            -o "$out/crispbasic/$program.ihx"
    done
fi

if [ -n "${COWGOL_SOURCE:-}" ]; then
    mkdir -p "$out/cowgol"
    compile_sdcc_provider large
    "$sdcc" -mmcs51 --model-large --stack-auto --std-c99 --opt-code-size \
        -c "$example/sdcc-console.c"
    cc=${COWGOL_HOST_CC:-cc}
    for program in named-button-led l293d; do
        python3 "$COWGOL_SOURCE/scripts/compile.py" "$example/$program.cow" \
            --bootstrap-cc "$cc" --cc "$cc" --profile embedded-console --ram-size 64 --emit c \
            -I "$lib/bindings/circuit" -I "$lib/bindings/cowgol/cgen" -o cowgol.c
        # Keep SDCC's address-space tag on Cgen workspace pointers. Use
        # same-type arithmetic for the static arena end, and halt on errors.
        sed -e 's/exit(1);/for (;;) {}/g' \
            -e 's/)(intptr_t)(ws+/)(ws+/g' \
            -e 's@i8\* __himem = .*;@i8* __himem = \&ram[COWGOL_RAM_SIZE / 8];@' \
            cowgol.c > program.c
        "$sdcc" -mmcs51 --model-large --stack-auto --std-c99 --opt-code-size \
            --iram-size 256 --xram-size 256 --code-size 8192 \
            -D__BYTE_ORDER__=1234 -D__ORDER_BIG_ENDIAN__=4321 -I"$lib/include" \
            program.c sdcc-console.rel gpio-circuit.rel gpio.rel l293d_circuit.rel provider-api.rel \
            -o "$out/cowgol/$program.ihx"
    done
fi

if [ -n "${LOGOC:-}" ]; then
    mkdir -p "$out/logo"
    compile_sdcc_provider large
    "$sdcc" -mmcs51 --model-large --stack-auto --std-c99 --opt-code-size \
        -c "$example/sdcc-console.c"
    for program in named-button-led l293d; do
        # SDCC cannot discard the rest of the generated binding at link time.
        awk '
            /^to cl(gpio(inputpullup|output|read|write)|buttondebounce|delayms|motor(begin|forward|reverse|coast|brake)) / { keep=1; count++ }
            keep { print }
            /^end$/ { keep=0 }
            END { if (count != 11 || keep) exit 1 }
        ' "$lib/bindings/circuit/peripherals.lgo" > program.lgo
        cat "$example/$program.lgo" >> program.lgo
        "$LOGOC" --target mcs51 program.lgo -o program.c
        "$sdcc" -mmcs51 --model-large --stack-auto --std-c99 --opt-code-size \
            --iram-size 256 --xram-size 256 --code-size 8192 \
            program.c sdcc-console.rel gpio-circuit.rel gpio.rel l293d_circuit.rel \
            -o "$out/logo/$program.ihx"
    done
fi
