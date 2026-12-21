#!/bin/sh
# SPDX-License-Identifier: MIT
set -eu

if [ "$#" -lt 2 ] || [ "$#" -gt 3 ]; then
    echo "Usage: $0 l293d|lcd20|gpio-motor|gpio-input|gpio-output|gpio|pwm|pwm-stop|button-led|gpio-peripherals|shift-registers|bmp280|servo|oled-text|sh1106-text|peripherals|spi-sensors|sensor-snapshots|ds1307|mcp23017|ds1621|adxl345|sht3x|pcf8574|hd44780|ds3231|mcp4725|at24c02|tcs34725|ina219|mpu6050|veml7700|sgp30|max7219|max7219-chain|mcp3008|bh1750|as5600|ssd1306|74hc595|74hc165|seven-segment|tmp36|keypad OUTPUT_DIRECTORY [pico|pico2]" >&2
    echo 'Add -stop to pcf8574, ds3231, mcp3008, bh1750, as5600, ssd1306, bmp280 or servo for a continuous lesson.' >&2
    exit 2
fi
# Select the compiler or the pair of ACK languages to build.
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
board=${3:-pico}
case "$board" in pico|pico2) ;; *) echo "Unsupported Pico SDK board: $board" >&2; exit 2 ;; esac
if [ "$mode" != ack ] || [ "$board" = pico2 ]; then
    : "${PICO_SDK_PATH:?Set PICO_SDK_PATH to the Raspberry Pi Pico SDK}"
fi
scenario=$1
continuous=
case "$scenario" in
    pcf8574-stop|ds3231-stop|mcp3008-stop|bh1750-stop|as5600-stop|ssd1306-stop|bmp280-stop|servo-stop)
        continuous=1
        scenario=${scenario%-stop}
        ;;
esac
oled=OFF
matrix_pair=OFF
if [ "$scenario" = max7219-chain ]; then matrix_pair=ON; fi
case "$scenario" in
    l293d|gpio-motor|gpio-input|gpio-output|gpio|pwm|pwm-stop|button-led|gpio-peripherals|shift-registers|74hc595|74hc165|seven-segment|tmp36|keypad|servo|max7219|max7219-chain|mcp3008) gpio_only=ON; lcd20=OFF ;;
    bmp280|peripherals|spi-sensors|sensor-snapshots|ds1307|mcp23017|ds1621|adxl345|sht3x|pcf8574|ds3231|mcp4725|at24c02|tcs34725|ina219|mpu6050|veml7700|sgp30|bh1750|as5600|ssd1306) gpio_only=OFF; lcd20=OFF ;;
    lcd20|hd44780) gpio_only=OFF; lcd20=ON ;;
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

lesson_source=$examples
if [ "$scenario" = button-led ] && [ -z "${CRISPBASIC_PROGRAM:-}" ]; then
    lesson_source=$work/continuous
    python3 "$lib/tools/prepare-continuous-button.py" "$examples" "$lesson_source"
elif [ -n "$continuous" ] && [ -z "${CRISPBASIC_PROGRAM:-}" ]; then
    lesson_source=$work/continuous
    python3 "$lib/tools/prepare-peripheral-stop.py" "$examples" "$lesson_source" "$scenario"
fi
case "$mode" in
    all) languages="crispbasic logo cowgol" ;;
    ack) languages= ;;
    *) languages=$mode ;;
esac
if [ "$mode" = all ] || [ "$mode" = crispbasic ]; then
    "$CRISPBASIC" compile "${CRISPBASIC_PROGRAM:-$lesson_source/$scenario.bas}" --target native --numeric-profile portable-integer \
        --allow-crisplib-circuit --crisplib-circuit-api "$lib/bindings/circuit/basic-native.json" --emit-c -o "$work/crispbasic.c"
fi
if [ "$mode" = all ] || [ "$mode" = logo ]; then
    logo_compiler=$(command -v "$LOGOC")
    case "$logo_compiler" in /*) ;; *) logo_compiler=$PWD/$logo_compiler ;; esac
    logo_source=$scenario.lgo
    case "$scenario" in
        gpio-input|gpio-output|gpio|pwm|pwm-stop|button-led|sensor-snapshots|gpio-peripherals|shift-registers|74hc595|74hc165|seven-segment|tmp36|keypad|bmp280|servo|ds1307|mcp23017|ds1621|adxl345|sht3x|pcf8574|hd44780|ds3231|mcp4725|at24c02|tcs34725|ina219|mpu6050|veml7700|sgp30|max7219|max7219-chain|mcp3008|bh1750|as5600|ssd1306)
            python3 "$lib/tools/prepare-circuit-logo.py" "$lib/bindings/circuit/peripherals.lgo" "$lesson_source/$scenario.lgo" > "$work/$logo_source"
            ;;
        *)
            cp "$lesson_source/$scenario.lgo" "$work/$logo_source"
            ;;
    esac
    (cd "$work" && "$logo_compiler" --target c89 "$logo_source" -o logo.c)
fi
if [ "$mode" = all ] || [ "$mode" = cowgol ]; then
    python3 "$COWGOL_SOURCE/scripts/compile.py" "$lesson_source/$scenario.cow" \
        --bootstrap-cc "$host_cc" --cc "$host_cc" --profile embedded-console \
        --ram-size 1024 --emit c -I "$lib/bindings/cowgol/cgen" -I "$lib/bindings/circuit" -o "$work/cowgol.c"
fi

for consumer in $languages; do
    cmake -S "$examples" -B "$work/$consumer" -G Ninja \
        -DCMAKE_BUILD_TYPE=MinSizeRel -DPICO_BOARD="$board" -DPICO_SDK_PATH="$PICO_SDK_PATH" \
        -DPROGRAM_C="$work/$consumer.c" -DPICO_NO_PICOTOOL=1 -DCIRCUIT_GPIO_ONLY="$gpio_only" -DCIRCUIT_LCD20="$lcd20" -DCIRCUIT_OLED="$oled" \
        -DCIRCUIT_MAX7219_PAIR="$matrix_pair"
    cmake --build "$work/$consumer" --parallel "${PICO_BUILD_JOBS:-2}"
    if [ "$board" = pico2 ]; then
        "${PICO_OBJCOPY:-arm-none-eabi-objcopy}" --strip-debug \
            "$work/$consumer/crisplib_pico_i2c.elf" "$out/$consumer.elf"
    fi
    "${PICOTOOL:-picotool}" uf2 convert "$work/$consumer/crisplib_pico_i2c.elf" "$out/$consumer.uf2"
done

[ "$mode" = all ] || [ "$mode" = ack ] || exit 0
ack=$(command -v "${ACK:-ack}")
cd "$work"
ack_target=rp2040
ack_ext=uf2
if [ "$board" = pico2 ]; then
    # Keep ACK's Thumb backend and language libraries. The SDK host boots
    # RP2350, then enters a separately linked EM image in XIP flash.
    ack_dir=${ACKDIR:-$(dirname "$(dirname "$ack")")}
    sed -e 's/0x10000100/0x10010000/g; s/0x20000000/0x20010000/g' \
        -e 's|{PLATFORMDIR}/boot.o|ack-pico2-boot.o|' \
        -e '/^name cv$/,$d' "$ack_dir/share/ack/descr/rp2040" > ack-pico2
    "$ack" -mrp2040 -c "$examples/ack-pico2-boot.s"
    ack_target=./ack-pico2
    ack_ext=out
fi
set -- "$port/i2c_bare.c" "$port/spi_gpio.c" "$port/i2c_circuit.c" "$port/servo.c" \
    "$port/gpio_circuit.c" "$core/i2c_gpio.c" "$core/pcf8574.c" "$core/hd44780.c" \
    "$core/i2c_peripherals.c" "$core/circuit_devices.c" "$core/spi_peripherals.c" \
    "$core/gpio.c" "$core/i2c_sensors.c"
ack_binding=
pascal_runtime=
if [ "$matrix_pair" = ON ]; then set -- -DCRISP_MAX7219_PAIR=1 "$@"; fi
if [ "$board" = pico2 ]; then set -- -DCRISP_RP2350_ACK=1 "$@"; fi
case "$scenario" in
    l293d)
        set -- -DCRISP_RP2040_L293D=1 "$@" "$core/l293d_circuit.c"
        ack_binding=$lib/bindings/ack/l293d_basic.c
        ;;
    pcf8574|hd44780|ds3231|mcp4725|at24c02|max7219|max7219-chain|mcp3008|bh1750|as5600|ssd1306)
        set -- -DCRISP_ACK_BUS "$@" "$core/circuit_api.c"
        if [ "$scenario" = hd44780 ]; then
            set -- "$@" "$core/circuit_text.c" "$lib/bindings/ack/circuit_text_basic.c"
        fi
        ack_binding=$lib/bindings/ack/circuit_basic.c
        pascal_runtime=$examples/ack-lesson-pascal.c
        ;;
    ds1307|mcp23017|ds1621|adxl345|sht3x)
        set -- -DCRISP_ACK_EXTENDED_I2C "$@" "$core/circuit_api.c"
        ack_binding=$lib/bindings/ack/circuit_basic.c
        pascal_runtime=$examples/ack-lesson-pascal.c
        ;;
    tcs34725|ina219|mpu6050|veml7700|sgp30)
        set -- -DCRISP_ACK_SENSOR_SNAPSHOTS "$@" "$core/circuit_api.c"
        ack_binding=$lib/bindings/ack/circuit_basic.c
        pascal_runtime=$examples/ack-lesson-pascal.c
        ;;
    sensor-snapshots)
        set -- -DCRISP_ACK_SNAPSHOT_WORKBENCH "$@" "$core/circuit_api.c"
        ack_binding=$lib/bindings/ack/circuit_basic.c
        pascal_runtime=$examples/ack-lesson-pascal.c
        ;;
    peripherals|spi-sensors)
        case "$scenario" in
            peripherals) set -- -DCRISP_ACK_I2C_PERIPHERALS "$@" ;;
            spi-sensors) set -- -DCRISP_ACK_SPI_SENSORS "$@" ;;
        esac
        pascal_runtime=$examples/ack-lesson-pascal.c
        ;;
    gpio-motor)
        set -- -DCRISP_ACK_GPIO_MOTOR "$@"
        pascal_runtime=$examples/ack-lesson-pascal.c
        ;;
    gpio-input|gpio-output|gpio|pwm|pwm-stop|button-led|gpio-peripherals|shift-registers|74hc595|74hc165|seven-segment|tmp36|keypad)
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
        set -- -DCRISP_ACK_LCD20 "$@" "$core/lcd_circuit.c"
        ack_binding=$lib/bindings/ack/lcd.c
        pascal_runtime=$examples/ack-lesson-pascal.c
        ;;
esac
ack_output=$out
if [ "$board" = pico2 ]; then ack_output=$work; fi
"$ack" -m"$ack_target" -.bas -ansi -O -I"$lib/include" \
    -o "$ack_output/ack-basic.$ack_ext" "$lesson_source/$scenario-ack.bas" "$@" "$port/i2c_ack_basic.c" ${ack_binding:+"$ack_binding"}
# ACK names its intermediate objects by basename. The Pascal servo lesson
# and the C provider both have the basename "servo".
cp "$lesson_source/$scenario.p" lesson.p
"$ack" -m"$ack_target" -.p -ansi -O -I"$lib/include" \
    -o "$ack_output/pascal.$ack_ext" lesson.p "$@" ${pascal_runtime:+"$pascal_runtime"}

if [ "$board" = pico2 ]; then
    for consumer in ack-basic pascal; do
        "$ack_dir/bin/aout2bin" -b 0x10010000 -r \
            "$work/$consumer.out" "$work/$consumer.bin"
        cat > "$work/$consumer.S" <<ASM
.section .ack_payload,"ax",%progbits
.balign 4
.global crisp_ack_vectors
crisp_ack_vectors:
.incbin "$work/$consumer.bin"
ASM
        cmake -S "$examples" -B "$work/$consumer" -G Ninja \
            -DCMAKE_BUILD_TYPE=MinSizeRel -DPICO_BOARD=pico2 -DPICO_SDK_PATH="$PICO_SDK_PATH" \
            -DACK_IMAGE="$work/$consumer.S" -DPICO_NO_PICOTOOL=1
        cmake --build "$work/$consumer" --parallel "${PICO_BUILD_JOBS:-2}"
        "${PICO_OBJCOPY:-arm-none-eabi-objcopy}" --strip-debug \
            "$work/$consumer/crisplib_pico_i2c.elf" "$out/$consumer.elf"
        "${PICOTOOL:-picotool}" uf2 convert "$work/$consumer/crisplib_pico_i2c.elf" "$out/$consumer.uf2"
    done
fi
