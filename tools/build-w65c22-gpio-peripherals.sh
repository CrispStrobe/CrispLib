#!/bin/sh
# SPDX-License-Identifier: MIT
set -eu

if [ "$#" -ne 2 ]; then
    echo "Usage: $0 OUTPUT_DIRECTORY gpio-motor|gpio-input|gpio-output|gpio|pwm|pwm-stop|button-led|servo|gpio-peripherals|shift-registers|74hc595|74hc165|seven-segment|tmp36|keypad" >&2
    echo 'Add -stop to a supported standalone Stop device name for a continuous lesson.' >&2
    exit 2
fi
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
if [ "$mode" != ack ]; then
    : "${MOS_EATER_CLANG:?Set MOS_EATER_CLANG to the LLVM-MOS Eater compiler}"
fi
lib=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
examples=$lib/examples/circuit
source=$examples/via-gpio-peripherals
port=$lib/c/ports/w65c22
core=$lib/c/core
scenario=$2
continuous=
case "$scenario" in
    servo-stop)
        continuous=1
        scenario=${scenario%-stop}
        ;;
esac
case "$scenario" in
    gpio-motor)
        names='gpio(input|output|read|write)|buttondebounce|ledpulse|delayms|motor(begin|forward|reverse|brake|coast)'
        count=12
        ;;
    gpio-input|gpio-output|gpio|pwm|pwm-stop|button-led) names='gpio(input|output|read|write)|button(debounce|poll|ispressed|event)|ledpulse|delayms'; count=10 ;;
    gpio-peripherals|shift-registers|74hc595|74hc165|seven-segment|tmp36) names='shift595(write|setoutput)|shift165(read|input)|segment595(digit|clear|show)|adc(select|readmillivolts)|tmp36(millivolts|temperature|frommillivolts)|delayms'; count=13 ;;
    servo) source=$examples/retro-servo; names=servopulse; count=1 ;;
    keypad) names='keypad4(scan|debounce|stablekey|pressedkey|releasedkey|keyascii)|delayms'; count=7 ;;
    *) echo "Unknown W65C22 peripheral fixture: $scenario" >&2; exit 2 ;;
esac
if [ "$mode" = all ] || [ "$mode" = ack ]; then
    : "${ACK:?Set ACK to the eater65c02-capable ACK executable}"
    : "${ACK_EATER_DESCR:?Set ACK_EATER_DESCR to the installed ACK eater65c02 descriptor}"
fi
mkdir -p "$1"
out=$(CDPATH= cd -- "$1" && pwd)
work=$(mktemp -d "$out/w65c22-gpio.XXXXXXXX")
trap 'rm -rf "$work"' EXIT
cd "$work"

if [ "$scenario" = button-led ] && [ -z "${CRISPBASIC_PROGRAM:-}" ]; then
    python3 "$lib/tools/prepare-continuous-button.py" "$source" "$work/continuous"
    source=$work/continuous
elif [ -n "$continuous" ] && [ -z "${CRISPBASIC_PROGRAM:-}" ]; then
    python3 "$lib/tools/prepare-peripheral-stop.py" "$source" "$work/continuous" "$scenario"
    source=$work/continuous
fi

slice_bindings() {
    awk -v names="$names" -v expected="$count" '
        /^#include/ { print }
        $0 ~ ("^(int|void) clb?(" names ")[(]") { keep=1; count++ }
        keep { print }
        /^}/ { keep=0 }
        END { if (count != expected || keep) exit 1 }
    ' "$1" > "${1##*/}"
}
slice_bindings "$core/circuit_api.c"
set -- -I"$lib/include" "$port/circuit.c" "$core/gpio.c"
case "$scenario" in
    gpio-motor)
        set -- "$@" -DCRISP_W65C22_L293D -DCRISP_L293D_PIN_FIRST=8 -DCRISP_L293D_PIN_LAST=15 "$core/l293d_circuit.c"
        ;;
    servo)
        set -- "$@" -DCRISP_W65C22_SERVO
        ;;
    gpio-peripherals|shift-registers|74hc595|74hc165|seven-segment|tmp36|keypad)
        set -- "$@" -DCRISP_W65C22_GADGETS "$core/spi_peripherals.c"
        ;;
esac
ack_via() {
    if [ "$scenario" = servo ]; then
        set -- -DCRISP_VIA_ACK_SERVO "$@" "$port/servo-gpascal.s"
    fi
    "$ACK" -m./via65c02 -ansi -O2 -DCRISP_VIA_BASE=0x7ff0 -DCRISP_VIA_T1_POLLS=32 "$@"
}
if [ "$mode" = all ] || [ "$mode" = crispbasic ]; then
    "$CRISPBASIC" compile "${CRISPBASIC_PROGRAM:-$source/$scenario.bas}" --target eater6502 \
        --allow-crisplib-circuit --crisplib-circuit-api "$lib/bindings/circuit/basic-native.json" --emit-c -o crispbasic.c
fi
case "$mode" in
    all) languages="crispbasic logo cowgol" ;;
    *) languages=$mode ;;
esac
if [ "$mode" = all ] || [ "$mode" = ack ]; then
    # Keep ACK's ROM copy of initialized RAM clear of the BASIC runtime.
    sed 's/-b7:0xF000/-b7:0xFC00/' "$ACK_EATER_DESCR" > via65c02
    slice_bindings "$lib/bindings/ack/circuit_basic.c"
    # Older ACK BASIC lexers end a REM statement at a colon.
    sed 's/^10 REM SPDX-License-Identifier: MIT$/10 REM SPDX-License-Identifier MIT/' \
        "$source/$scenario-ack.bas" > fixture.bas
    ack_via "$@" -.bas fixture.bas "$port/ack-basic.c" \
        "$examples/via-ack-basic-console.c" circuit_api.c circuit_basic.c -o "$out/ack-basic.rom"
    cp "$source/$scenario.p" fixture.p
    ack_via "$@" -.p fixture.p circuit_api.c -o "$out/pascal.rom"
fi
[ "$mode" != ack ] || exit 0
if [ "$mode" = all ] || [ "$mode" = cowgol ]; then
    host_cc=${COWGOL_HOST_CC:-cc}
    python3 "$COWGOL_SOURCE/scripts/compile.py" "$source/$scenario.cow" \
        --bootstrap-cc "$host_cc" --cc "$host_cc" --profile embedded-console --ram-size 1024 --emit c \
        -I "$lib/bindings/cowgol/cgen" -I "$lib/bindings/circuit" -o cowgol.c
fi

if [ "$mode" = all ] || [ "$mode" = logo ]; then
    python3 "$lib/tools/prepare-circuit-logo.py" "$lib/bindings/circuit/peripherals.lgo" "$source/$scenario.lgo" > source.lgo
    "$LOGOC" --target c89 source.lgo -o logo.c
fi

for language in $languages; do
    "$MOS_EATER_CLANG" -Os -I"$lib" -I"$lib/include" -Dmain=crisp_via_program \
        -c "$language.c" -o "$language.o"
    "$MOS_EATER_CLANG" -Os "$@" "$language.o" "$examples/via-main.c" \
        "$examples/via-llvm-mos-console.c" circuit_api.c -o "$out/$language.rom"
done
