#!/bin/sh
# SPDX-License-Identifier: MIT
set -eu

if [ "$#" -ne 2 ]; then
    echo "Usage: $0 l293d|lcd20 OUTPUT_DIRECTORY" >&2
    exit 2
fi
: "${CRISPBASIC:?Set CRISPBASIC to the compact CrispBASIC CLI}"
: "${LOGOC:?Set LOGOC to the compact Logo compiler with Circuit enabled}"
: "${COWGOL_SOURCE:?Set COWGOL_SOURCE to the Cowgol checkout}"
: "${PICO_SDK_PATH:?Set PICO_SDK_PATH to the Raspberry Pi Pico SDK}"
scenario=$1
case "$scenario" in
    l293d) gpio_only=ON; lcd20=OFF ;;
    lcd20) gpio_only=OFF; lcd20=ON ;;
    *) echo "Unsupported Pico Circuit example: $scenario" >&2; exit 2 ;;
esac
host_cc=${COWGOL_HOST_CC:-cc}
ack=$(command -v "${ACK:-ack}")
lib=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
examples=$lib/examples/circuit/pico-i2c
port=$lib/c/ports/rp2040
core=$lib/c/core
mkdir -p "$2"
out=$(CDPATH= cd -- "$2" && pwd)
work=$(mktemp -d "$out/build.XXXXXXXX")

"$CRISPBASIC" compile "$examples/$scenario.bas" --target native --numeric-profile portable-integer \
    --allow-crisplib-circuit --crisplib-circuit-api "$lib/bindings/circuit/basic-native.json" --emit-c -o "$work/crispbasic.c"
"$LOGOC" --target c89 "$examples/$scenario.lgo" -o "$work/logo.c"
python3 "$COWGOL_SOURCE/scripts/compile.py" "$examples/$scenario.cow" \
    --bootstrap-cc "$host_cc" --cc "$host_cc" --profile embedded-console \
    --ram-size 1024 --emit c -I "$lib/bindings/cowgol/cgen" -o "$work/cowgol.c"

for consumer in crispbasic logo cowgol; do
    cmake -S "$examples" -B "$work/$consumer" -G Ninja \
        -DCMAKE_BUILD_TYPE=MinSizeRel -DPICO_SDK_PATH="$PICO_SDK_PATH" \
        -DPROGRAM_C="$work/$consumer.c" -DPICO_NO_PICOTOOL=1 -DCIRCUIT_GPIO_ONLY="$gpio_only" -DCIRCUIT_LCD20="$lcd20"
    cmake --build "$work/$consumer"
    "${PICOTOOL:-picotool}" uf2 convert "$work/$consumer/crisplib_pico_i2c.elf" "$out/$consumer.uf2"
done

cd "$work"
set -- "$port/i2c_bare.c" "$port/spi_gpio.c" "$port/i2c_circuit.c" "$port/servo.c" \
    "$port/gpio_circuit.c" "$core/i2c_gpio.c" "$core/pcf8574.c" "$core/hd44780.c" \
    "$core/i2c_peripherals.c" "$core/circuit_devices.c" "$core/spi_peripherals.c" \
    "$core/gpio.c" "$core/i2c_sensors.c"
ack_binding=
case "$scenario" in
    l293d)
        set -- -DCRISP_RP2040_L293D=1 "$@" "$core/l293d_circuit.c"
        ack_binding=$lib/bindings/ack/l293d_basic.c
        ;;
    lcd20)
        set -- "$@" "$core/lcd_circuit.c"
        ack_binding=$lib/bindings/ack/lcd.c
        ;;
esac
"$ack" -mrp2040 -.bas -ansi -O -I"$lib/include" \
    -o "$out/ack-basic.uf2" "$examples/$scenario-ack.bas" "$@" "$port/i2c_ack_basic.c" ${ack_binding:+"$ack_binding"}
"$ack" -mrp2040 -.p -ansi -O -I"$lib/include" \
    -o "$out/pascal.uf2" "$examples/$scenario.p" "$@"
