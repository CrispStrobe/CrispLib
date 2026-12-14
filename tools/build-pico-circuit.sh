#!/bin/sh
# SPDX-License-Identifier: MIT
set -eu

if [ "$#" -lt 2 ] || [ "$#" -gt 3 ]; then
    echo "Usage: $0 l293d|lcd20|gpio-peripherals|bmp280|servo|oled-text|sh1106-text OUTPUT_DIRECTORY [pico|pico2]" >&2
    exit 2
fi
: "${CRISPBASIC:?Set CRISPBASIC to the compact CrispBASIC CLI}"
if [ -z "${CRISPBASIC_PROGRAM:-}" ]; then
    : "${LOGOC:?Set LOGOC to the compact Logo compiler with Circuit enabled}"
    : "${COWGOL_SOURCE:?Set COWGOL_SOURCE to the Cowgol checkout}"
else
    CRISPBASIC_PROGRAM=$(CDPATH= cd -- "$(dirname -- "$CRISPBASIC_PROGRAM")" && pwd)/$(basename -- "$CRISPBASIC_PROGRAM")
fi
: "${PICO_SDK_PATH:?Set PICO_SDK_PATH to the Raspberry Pi Pico SDK}"
board=${3:-pico}
case "$board" in pico|pico2) ;; *) echo "Unsupported Pico SDK board: $board" >&2; exit 2 ;; esac
scenario=$1
oled=OFF
case "$scenario" in
    l293d|gpio-peripherals|servo) gpio_only=ON; lcd20=OFF ;;
    bmp280) gpio_only=OFF; lcd20=OFF ;;
    lcd20) gpio_only=OFF; lcd20=ON ;;
    oled-text|sh1106-text) gpio_only=OFF; lcd20=OFF; oled=ON ;;
    *) echo "Unsupported Pico Circuit example: $scenario" >&2; exit 2 ;;
esac
host_cc=${COWGOL_HOST_CC:-cc}
lib=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
examples=$lib/examples/circuit/pico-i2c
port=$lib/c/ports/rp2040
core=$lib/c/core
mkdir -p "$2"
out=$(CDPATH= cd -- "$2" && pwd)
work=$(mktemp -d "$out/build.XXXXXXXX")
trap 'rm -rf "$work"' EXIT

languages=crispbasic
"$CRISPBASIC" compile "${CRISPBASIC_PROGRAM:-$examples/$scenario.bas}" --target native --numeric-profile portable-integer \
    --allow-crisplib-circuit --crisplib-circuit-api "$lib/bindings/circuit/basic-native.json" --emit-c -o "$work/crispbasic.c"
if [ -z "${CRISPBASIC_PROGRAM:-}" ]; then
    languages="crispbasic logo cowgol"
    logo_source=$examples/$scenario.lgo
    case "$scenario" in
        gpio-peripherals|bmp280|servo)
            cat "$lib/bindings/circuit/peripherals.lgo" "$logo_source" > "$work/logo.lgo"
            logo_source=$work/logo.lgo
            ;;
    esac
    "$LOGOC" --target c89 "$logo_source" -o "$work/logo.c"
    python3 "$COWGOL_SOURCE/scripts/compile.py" "$examples/$scenario.cow" \
        --bootstrap-cc "$host_cc" --cc "$host_cc" --profile embedded-console \
        --ram-size 1024 --emit c -I "$lib/bindings/cowgol/cgen" -I "$lib/bindings/circuit" -o "$work/cowgol.c"
fi

for consumer in $languages; do
    cmake -S "$examples" -B "$work/$consumer" -G Ninja \
        -DCMAKE_BUILD_TYPE=MinSizeRel -DPICO_BOARD="$board" -DPICO_SDK_PATH="$PICO_SDK_PATH" \
        -DPROGRAM_C="$work/$consumer.c" -DPICO_NO_PICOTOOL=1 -DCIRCUIT_GPIO_ONLY="$gpio_only" -DCIRCUIT_LCD20="$lcd20" -DCIRCUIT_OLED="$oled"
    cmake --build "$work/$consumer" --parallel "${PICO_BUILD_JOBS:-2}"
    if [ "$board" = pico2 ]; then
        "${PICO_OBJCOPY:-arm-none-eabi-objcopy}" --strip-debug \
            "$work/$consumer/crisplib_pico_i2c.elf" "$out/$consumer.elf"
    fi
    "${PICOTOOL:-picotool}" uf2 convert "$work/$consumer/crisplib_pico_i2c.elf" "$out/$consumer.uf2"
done

[ -z "${CRISPBASIC_PROGRAM:-}" ] && [ "$board" = pico ] || exit 0
ack=$(command -v "${ACK:-ack}")
cd "$work"
set -- "$port/i2c_bare.c" "$port/spi_gpio.c" "$port/i2c_circuit.c" "$port/servo.c" \
    "$port/gpio_circuit.c" "$core/i2c_gpio.c" "$core/pcf8574.c" "$core/hd44780.c" \
    "$core/i2c_peripherals.c" "$core/circuit_devices.c" "$core/spi_peripherals.c" \
    "$core/gpio.c" "$core/i2c_sensors.c"
ack_binding=
pascal_runtime=
case "$scenario" in
    l293d)
        set -- -DCRISP_RP2040_L293D=1 "$@" "$core/l293d_circuit.c"
        ack_binding=$lib/bindings/ack/l293d_basic.c
        ;;
    gpio-peripherals)
        set -- "$@" "$core/circuit_api.c"
        ack_binding=$lib/bindings/ack/circuit_basic.c
        ;;
    oled-text|sh1106-text)
        set -- -DCRISP_RP2040_OLED=1 -DCRISP_ACK_SERVICE=1 "$@" "$core/ssd1306_canvas.c" "$core/ssd1306_circuit.c"
        ack_binding=$lib/bindings/ack/oled.c
        pascal_runtime=$examples/ack-lesson-pascal.c
        ;;
    bmp280|servo)
        case "$scenario" in
            bmp280) set -- -DCRISP_ACK_BMP280 "$@" ;;
            servo) set -- -DCRISP_ACK_SERVO "$@" ;;
        esac
        set -- "$@" "$core/circuit_api.c"
        ack_binding=$lib/bindings/ack/circuit_basic.c
        pascal_runtime=$examples/ack-lesson-pascal.c
        ;;
    lcd20)
        set -- "$@" "$core/lcd_circuit.c"
        ack_binding=$lib/bindings/ack/lcd.c
        ;;
esac
"$ack" -mrp2040 -.bas -ansi -O -I"$lib/include" \
    -o "$out/ack-basic.uf2" "$examples/$scenario-ack.bas" "$@" "$port/i2c_ack_basic.c" ${ack_binding:+"$ack_binding"}
# ACK names its intermediate objects by basename. The Pascal servo lesson
# and the C provider both have the basename "servo".
cp "$examples/$scenario.p" lesson.p
"$ack" -mrp2040 -.p -ansi -O -I"$lib/include" \
    -o "$out/pascal.uf2" lesson.p "$@" ${pascal_runtime:+"$pascal_runtime"}
