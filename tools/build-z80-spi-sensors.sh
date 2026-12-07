#!/bin/sh
# SPDX-License-Identifier: MIT
set -eu

if [ "$#" -ne 1 ]; then
    echo "Usage: $0 OUTPUT_DIRECTORY" >&2
    exit 2
fi
: "${ACK:?Set ACK to the CP/M-capable ACK executable}"
: "${CRISPBASIC:?Set CRISPBASIC to the CrispBASIC CLI}"
: "${LOGOC:?Set LOGOC to the compact Logo compiler with Circuit enabled}"
: "${COWGOL_SOURCE:?Set COWGOL_SOURCE to the Cowgol checkout}"
lib=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
examples=$lib/examples/circuit/z80-spi
port=$lib/c/ports/z80-latch
core=$lib/c/core
mkdir -p "$1"
cd "$1"
out=$(pwd)
work=$(mktemp -d "$out/z80-spi-build.XXXXXXXX")
cd "$work"

cpm_circuit() {
    "$ACK" -mcpm -O -I"$lib" -I"$lib/include" -DCRISP_I2C_DISPLAY_SENSORS_ONLY \
        -DCRISP_I2C_GPIO_CPU_PACES_PINS "$@" "$port/spi-sensor-circuit.c" "$port/i80.s" \
        "$port/spi-i80.s" "$core/i2c_gpio.c" "$core/spi_peripherals.c" "$core/circuit_devices.c"
}

cpm_circuit -.bas "$examples/spi-sensors-ack.bas" -o "$out/ack-basic.com"
cpm_circuit -.p "$examples/spi-sensors.p" -o "$out/pascal.com"
"$CRISPBASIC" compile "$examples/spi-sensors.bas" --target cpm8080 \
    --allow-crisplib-circuit --emit-c -o crispbasic.c
"$LOGOC" --target c89 "$examples/spi-sensors.lgo" -o logo.c
mkdir provider
cd provider
cpm_circuit -c
set --
for file in ./*.o; do
    set -- "$@" --link "$file"
done
python3 "$COWGOL_SOURCE/scripts/build-em.py" --model em22 --target cpm --ack "$ACK" -O \
    -I "$lib/bindings/cowgol/em22" "$@" -o "$out/cowgol.com" "$examples/spi-sensors.cow"

cd "$work"
for consumer in crispbasic logo; do
    "$ACK" -mcpm -O -ansi -Dmain=crisp_program_main -I"$lib" -I"$lib/include" \
        "$consumer.c" "$examples/cpm-example-stack.s" provider/*.o -o "$out/$consumer.com"
done
