#!/bin/sh
# SPDX-License-Identifier: MIT
set -eu

if [ "$#" -lt 1 ] || [ "$#" -gt 2 ]; then
    echo "Usage: $0 OUTPUT_DIRECTORY [gpio-motor|shift-registers|tmp36|keypad]" >&2
    exit 2
fi
if [ -z "${ACKDIR:-}" ] && [ -z "${CRISPBASIC:-}" ] && [ -z "${COWGOL_SOURCE:-}" ] && [ -z "${LOGOC:-}" ]; then
    echo 'Set ACKDIR, CRISPBASIC, COWGOL_SOURCE, or LOGOC to select at least one toolchain.' >&2
    exit 2
fi
if [ -n "${CRISPBASIC_PROGRAM:-}" ]; then
    : "${CRISPBASIC:?Set CRISPBASIC to the CrispBASIC CLI}"
    CRISPBASIC_PROGRAM=$(CDPATH= cd -- "$(dirname -- "$CRISPBASIC_PROGRAM")" && pwd)/$(basename -- "$CRISPBASIC_PROGRAM")
fi
lib=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
example=$lib/examples/circuit/stc89
mkdir -p "$1"
out=$(CDPATH= cd -- "$1" && pwd)
work=$(mktemp -d "$out/stc89-build.XXXXXXXX")
trap 'rm -rf "$work"' EXIT
cd "$work"

scenario=${2:-gpio-motor}
core=$lib/c/core
port=$lib/c/ports/stc89
case "$scenario" in
    gpio-motor)
        programs="named-button-led l293d"
        names='gpio(inputpullup|output|read|write)|buttondebounce|delayms|motor(begin|forward|reverse|coast|brake)'
        count=11
        define=-DCRISP_L293D_PIN_LAST=7
        set -- "$port/gpio-circuit.c" "$core/gpio.c" "$core/l293d_circuit.c"
        ;;
    shift-registers)
        programs=$scenario
        names='shift595write|shift165read|segment595(digit|clear)|delayms'
        count=5
        define=-DCRISP_STC89_SHIFT
        set -- "$port/gpio-circuit.c"
        ;;
    tmp36)
        programs=$scenario
        names='adcselect|tmp36millivolts|delayms'
        count=3
        define=-DCRISP_STC89_ADC
        set -- "$port/gpio-circuit.c"
        ;;
    keypad)
        programs=$scenario
        names='keypad4scan|delayms'
        count=2
        define=-DCRISP_STC89_KEYPAD
        set -- "$port/gpio-circuit.c"
        ;;
    *) echo "Unknown STC89 example: $scenario" >&2; exit 2 ;;
esac

slice_bindings() {
    for source do
        awk -v names="$names" -v expected="$count" '
            /^#include/ { print }
            $0 ~ ("^(int|void) clb?(" names ")[(]") { keep=1; count++ }
            keep { print }
            /^}/ { keep=0 }
            END { if (count != expected || keep) exit 1 }
        ' "$source" > "${source##*/}"
    done
}
slice_bindings "$core/circuit_api.c"
if [ -z "${CRISPBASIC_PROGRAM:-}" ] && [ -n "${ACKDIR:-}" ]; then
    slice_bindings "$lib/bindings/ack/circuit_basic.c"
fi
native_objs=
sdcc_objs=
for source do
    name=${source##*/}
    native_objs="$native_objs ${name%.c}.o"
    sdcc_objs="$sdcc_objs ${name%.c}.rel"
done

if [ -z "${CRISPBASIC_PROGRAM:-}" ] && [ -n "${ACKDIR:-}" ]; then
    ack="${ACK:-$ACKDIR/bin/ack}"
    "$ack" -mstc89 -O -ansi -I"$lib/include" "$define" -c "$@" circuit_api.c circuit_basic.c
    mkdir -p "$out/ack-basic"
    for program in $programs; do
        cp "$example/$program.p" "$example/$program-ack.bas" .
        "$ack" -mstc89 -O -o "$out/$program.ihx" "$program.p" \
            $native_objs circuit_api.o
        "$ack" -mstc89 -O -o "$out/ack-basic/$program.ihx" "$program-ack.bas" \
            $native_objs circuit_api.o circuit_basic.o
    done
fi

sdcc=${SDCC:-sdcc}
compile_sdcc_provider() {
    model=$1
    shift
    for source in "$@" circuit_api.c; do
        "$sdcc" -mmcs51 "--model-$model" --stack-auto --std-c99 --opt-code-size \
            "$define" -I"$lib/include" -c "$source"
    done
}

if [ -n "${CRISPBASIC:-}" ]; then
    basic_out=$out/crispbasic
    if [ -n "${CRISPBASIC_PROGRAM:-}" ]; then
        programs=crispbasic
        basic_out=$out
    fi
    mkdir -p "$basic_out"
    compile_sdcc_provider small "$@"
    for program in $programs; do
        "$CRISPBASIC" compile "${CRISPBASIC_PROGRAM:-$example/$program.bas}" --target stc89c52rc \
            --allow-crisplib-circuit --crisplib-circuit-api "$lib/bindings/circuit/basic-native.json" \
            --emit-c -o "$program.c"
        python3 "$lib/tools/prepare-stc89-basic-c.py" "$program.c" program.c
        "$sdcc" -mmcs51 --model-small --stack-auto --std-c99 --opt-code-size \
            --iram-size 256 --xram-size 256 --code-size 8192 -I"$lib/include" \
            program.c $sdcc_objs circuit_api.rel \
            -o "$basic_out/$program.ihx"
    done
fi

[ -z "${CRISPBASIC_PROGRAM:-}" ] || exit 0

if [ -n "${COWGOL_SOURCE:-}" ]; then
    cowgol_bindings=$lib/bindings/circuit
    if [ "$scenario" != gpio-motor ]; then
        # The provider validates operands. Preserve the digit guard that
        # distinguishes Segment595Digit from the clear sentinel (16).
        awk -v names="$names" -v expected="$count" '
            /^sub / { keep=(tolower($0) ~ ("^sub cl(" names ")[(]")); if (keep) count++ }
            keep && /^    if / && $0 !~ /[(]digit / { skip=1 }
            keep && !skip { print }
            /^    end if;/ { skip=0 }
            /^end sub;/ { keep=0 }
            END { if (count != expected || keep || skip) exit 1 }
        ' "$cowgol_bindings/peripherals.coh" > peripherals.coh
        cowgol_bindings=$work
    fi
    mkdir -p "$out/cowgol"
    compile_sdcc_provider large "$@"
    "$sdcc" -mmcs51 --model-large --stack-auto --std-c99 --opt-code-size \
        -c "$example/sdcc-console.c"
    cc=${COWGOL_HOST_CC:-cc}
    for program in $programs; do
        python3 "$COWGOL_SOURCE/scripts/compile.py" "$example/$program.cow" \
            --bootstrap-cc "$cc" --cc "$cc" --profile embedded-console --ram-size 64 --emit c \
            -I "$cowgol_bindings" -I "$lib/bindings/cowgol/cgen" -o cowgol.c
        # Keep SDCC's address-space tag on Cgen workspace pointers. Use
        # same-type arithmetic for the static arena end, and halt on errors.
        sed -e 's/exit(1);/for (;;) {}/g' \
            -e 's/)(intptr_t)(ws+/)(ws+/g' \
            -e 's@i8\* __himem = .*;@i8* __himem = \&ram[COWGOL_RAM_SIZE / 8];@' \
            cowgol.c > program.c
        "$sdcc" -mmcs51 --model-large --stack-auto --std-c99 --opt-code-size \
            --iram-size 256 --xram-size 256 --code-size 8192 \
            -D__BYTE_ORDER__=1234 -D__ORDER_BIG_ENDIAN__=4321 -I"$lib/include" \
            program.c sdcc-console.rel $sdcc_objs \
            -o "$out/cowgol/$program.ihx"
    done
fi

if [ -n "${LOGOC:-}" ]; then
    mkdir -p "$out/logo"
    compile_sdcc_provider large "$@"
    "$sdcc" -mmcs51 --model-large --stack-auto --std-c99 --opt-code-size \
        -c "$example/sdcc-console.c"
    for program in $programs; do
        # SDCC cannot discard the rest of the generated binding at link time.
        awk -v names="$names" -v expected="$count" -v scenario="$scenario" '
            $0 ~ ("^to cl(" names ")( |$)") { keep=1; count++ }
            keep && (scenario == "gpio-motor" || $1 != "if" || $2 == ":digit") { print }
            /^end$/ { keep=0 }
            END { if (count != expected || keep) exit 1 }
        ' "$lib/bindings/circuit/peripherals.lgo" > program.lgo
        cat "$example/$program.lgo" >> program.lgo
        "$LOGOC" --target mcs51 program.lgo -o program.c
        "$sdcc" -mmcs51 --model-large --stack-auto --std-c99 --opt-code-size \
            --iram-size 256 --xram-size 256 --code-size 8192 \
            program.c sdcc-console.rel $sdcc_objs circuit_api.rel \
            -o "$out/logo/$program.ihx"
    done
fi
