#!/bin/sh
# SPDX-License-Identifier: MIT
set -eu

if [ "$#" -ne 1 ]; then
    echo "Usage: $0 OUTPUT_DIRECTORY" >&2
    exit 2
fi
: "${CRISPBASIC:?Set CRISPBASIC to the CrispBASIC CLI}"
: "${LOGOC:?Set LOGOC to the compact Logo compiler with Circuit enabled}"
: "${COWGOL_SOURCE:?Set COWGOL_SOURCE to the Cowgol checkout}"
cc=${AVR_CC:-avr-gcc}
objcopy=${AVR_OBJCOPY:-avr-objcopy}
host_cc=${COWGOL_HOST_CC:-cc}
lib=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
examples=$lib/examples/circuit/atmega328p
port=$lib/c/ports/atmega328p
core=$lib/c/core
mkdir -p "$1"
cd "$1"
out=$(pwd)
work=$(mktemp -d "$out/atmega328p-build.XXXXXXXX")
cd "$work"

"$CRISPBASIC" compile "$examples/spi-sensors.bas" --target native --numeric-profile portable-integer \
    --allow-crisplib-circuit --emit-c -o crispbasic.c
"$LOGOC" --target c89 "$examples/spi-sensors.lgo" -o logo.c
python3 "$COWGOL_SOURCE/scripts/compile.py" "$examples/spi-sensors.cow" \
    --bootstrap-cc "$host_cc" --cc "$host_cc" --profile embedded-console \
    --ram-size 1024 --emit c -I "$lib/bindings/cowgol/cgen" -o cowgol.c
for language in crispbasic logo cowgol; do
    "$cc" -mmcu=atmega328p -DF_CPU=16000000UL -Os -ffunction-sections -fdata-sections \
        -I"$lib" -I"$lib/include" -Dmain=crisp_avr_program -c "$language.c" -o "$language.o"
    "$cc" -mmcu=atmega328p -DF_CPU=16000000UL -Os -ffunction-sections -fdata-sections -Wl,--gc-sections \
        -I"$lib/include" -DCRISP_I2C_DISPLAY_SENSORS_ONLY "$language.o" "$examples/main.c" \
        "$port/spi-sensor-circuit.c" "$core/i2c_gpio.c" "$core/spi_peripherals.c" \
        "$core/circuit_devices.c" -o "$out/$language.elf"
    "$objcopy" -O ihex -R .eeprom "$out/$language.elf" "$out/$language.hex"
done
