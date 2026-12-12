#!/bin/sh
# SPDX-License-Identifier: MIT
set -eu

if [ "$#" -ne 1 ]; then
    echo "Usage: $0 OUTPUT_DIRECTORY" >&2
    exit 2
fi
: "${ACKDIR:?Set ACKDIR to the ACK installation containing the stc89 platform}"
ack="${ACK:-$ACKDIR/bin/ack}"
lib=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
mkdir -p "$1"
out=$(CDPATH= cd -- "$1" && pwd)
work=$(mktemp -d "$out/stc89-build.XXXXXXXX")
trap 'rm -rf "$work"' EXIT
cd "$work"
"$ack" -mstc89 -O -ansi -I"$lib/include" -DCRISP_L293D_PIN_LAST=7 -c \
    "$lib/c/ports/stc89/gpio-circuit.c" "$lib/c/core/gpio.c" \
    "$lib/c/core/l293d_circuit.c" "$lib/c/core/circuit_api.c"
for program in named-button-led l293d; do
    cp "$lib/examples/circuit/stc89/$program.p" .
    "$ack" -mstc89 -O -o "$out/$program.ihx" "$program.p" \
        gpio-circuit.o gpio.o l293d_circuit.o circuit_api.o
done
