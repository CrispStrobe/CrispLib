#!/bin/sh
# SPDX-License-Identifier: MIT
set -eu

if [ "$#" -lt 1 ] || [ "$#" -gt 2 ]; then
    echo "Usage: $0 OUTPUT_DIRECTORY [spi-sensors|i2c-peripherals|sensor-snapshots|l293d|gpio-motor|gpio-input|gpio-output|gpio|pwm|pwm-stop|button-led|gpio-peripherals|shift-registers|bmp280|servo|lcd20|oled-text|sh1106-text|pcf8574|hd44780|ds3231|mcp4725|at24c02|tcs34725|ina219|mpu6050|veml7700|sgp30|ds1307|mcp23017|ds1621|adxl345|sht3x|max7219|max7219-chain|mcp3008|bh1750|as5600|ssd1306|74hc595|74hc165|seven-segment|tmp36|keypad]" >&2
    echo 'Add -stop to pcf8574, ds3231, mcp3008, bh1750, as5600, ssd1306, bmp280 or servo for a continuous lesson.' >&2
    exit 2
fi
# Select a single compiler for an edited BASIC lesson or a stock Logo or Cowgol lesson.
case "${CRISPLIB_LOGO_ONLY:-0}:${CRISPLIB_COWGOL_ONLY:-0}" in
    0:0) mode=all ;;
    1:0) mode=logo ;;
    0:1) mode=cowgol ;;
    *)
        echo 'Select at most one of CRISPLIB_LOGO_ONLY=1 and CRISPLIB_COWGOL_ONLY=1.' >&2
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
cc=${AVR_CC:-avr-gcc}
objcopy=${AVR_OBJCOPY:-avr-objcopy}
host_cc=${COWGOL_HOST_CC:-cc}
lib=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
examples=$lib/examples/circuit/atmega328p
port=$lib/c/ports/atmega328p
core=$lib/c/core
output=$1
scenario=${2:-spi-sensors}
# Use the same board provider and bindings for the continuous variant.
continuous=
case "$scenario" in
    pcf8574-stop|ds3231-stop|mcp3008-stop|bh1750-stop|as5600-stop|ssd1306-stop|bmp280-stop|servo-stop)
        continuous=1
        scenario=${scenario%-stop}
        ;;
esac
case "$scenario" in
    bmp280)
        set -- -DCRISP_BMP280_FIXED32 "$port/bmp280-circuit.c" "$core/i2c_gpio.c" "$core/circuit_devices.c"
        ;;
    servo)
        set -- -DCRISP_AVR_SERVO "$port/gpio-circuit.c" "$core/gpio.c" "$core/l293d_circuit.c"
        ;;
    lcd20)
        set -- -DCRISP_LCD20_EXAMPLE "$port/i2c-peripheral-circuit.c" "$core/i2c_gpio.c" \
            "$core/hd44780.c" "$core/pcf8574.c" "$core/i2c_peripherals.c" "$core/lcd_circuit.c"
        ;;
    oled-text|sh1106-text)
        set -- -DCRISP_AVR_OLED_EXAMPLE -DCRISP_I2C_DISPLAY_SENSORS_ONLY "$port/oled-circuit.c" \
            "$core/i2c_gpio.c" "$core/circuit_devices.c" "$core/ssd1306_canvas.c" "$core/ssd1306_circuit.c"
        ;;
    spi-sensors|max7219|max7219-chain|mcp3008|bh1750|as5600|ssd1306)
        set -- -DCRISP_I2C_DISPLAY_SENSORS_ONLY "$port/spi-sensor-circuit.c" "$core/i2c_gpio.c" \
            "$core/spi_peripherals.c" "$core/circuit_devices.c"
        if [ "$scenario" = max7219-chain ]; then
            set -- -DCRISP_MAX7219_PAIR "$@"
        fi
        ;;
    i2c-peripherals|pcf8574|hd44780|ds3231|mcp4725|at24c02)
        set -- -DCRISP_LCD20_EXAMPLE "$port/i2c-peripheral-circuit.c" "$core/i2c_gpio.c" \
            "$core/hd44780.c" "$core/pcf8574.c" "$core/i2c_peripherals.c"
        ;;
    ds1307|mcp23017|ds1621|adxl345|sht3x)
        set -- "$port/i2c-device-circuit.c" "$core/i2c_gpio.c" "$core/i2c_peripherals.c" "$core/i2c_sensors.c"
        ;;
    sensor-snapshots|tcs34725|ina219|mpu6050|veml7700|sgp30)
        set -- "$port/i2c-snapshot-circuit.c" "$core/i2c_gpio.c" "$core/i2c_sensors.c"
        ;;
    gpio-peripherals|shift-registers|74hc595|74hc165|seven-segment|tmp36|keypad)
        set -- -DCRISP_AVR_GPIO_PERIPHERALS "$port/gpio-circuit.c" "$core/gpio.c" \
            "$core/l293d_circuit.c" "$core/spi_peripherals.c"
        ;;
    gpio-input|gpio-output|gpio|pwm|pwm-stop|button-led|l293d|gpio-motor)
        set -- -DCRISP_L293D_PIN_FIRST=2 -DCRISP_L293D_PIN_LAST=19 \
            "$port/gpio-circuit.c" "$core/gpio.c" "$core/l293d_circuit.c"
        ;;
    *)
        echo "Unknown ATmega328P example: $scenario" >&2
        exit 2
        ;;
esac
mkdir -p "$output"
cd "$output"
out=$(pwd)
work=$(mktemp -d "$out/atmega328p-build.XXXXXXXX")
trap 'rm -rf "$work"' EXIT
cd "$work"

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
    *) languages=$mode ;;
esac
if [ "$mode" = all ] || [ "$mode" = crispbasic ]; then
    "$CRISPBASIC" compile "${CRISPBASIC_PROGRAM:-$lesson_source/$scenario.bas}" --target native --numeric-profile portable-integer \
        --allow-crisplib-circuit --crisplib-circuit-api "$lib/bindings/circuit/basic-native.json" --emit-c -o "crispbasic.c"
fi
if [ "$mode" = all ] || [ "$mode" = logo ]; then
    case "$scenario" in
        i2c-peripherals|pcf8574|hd44780|ds3231|mcp4725|at24c02|sensor-snapshots|tcs34725|ina219|mpu6050|veml7700|sgp30|ds1307|mcp23017|ds1621|adxl345|sht3x|max7219|max7219-chain|mcp3008|bh1750|as5600|ssd1306|gpio-peripherals|shift-registers|74hc595|74hc165|seven-segment|tmp36|keypad|bmp280|servo|gpio-input|gpio-output|gpio|pwm|pwm-stop|button-led|gpio-motor)
            python3 "$lib/tools/prepare-circuit-logo.py" "$lib/bindings/circuit/peripherals.lgo" "$lesson_source/$scenario.lgo" > logo.lgo
            "$LOGOC" --target c89 logo.lgo -o logo.c
            ;;
        oled-text|sh1106-text)
            # The compact integer emitter has no interpreter frame table.
            cp "$lesson_source/$scenario.lgo" "$scenario.lgo"
            "$LOGOC" --target mcs51 "$scenario.lgo" -o logo.c
            ;;
        *)
            cp "$lesson_source/$scenario.lgo" "$scenario.lgo"
            "$LOGOC" --target c89 "$scenario.lgo" -o logo.c
            ;;
    esac
fi
if [ "$mode" = all ] || [ "$mode" = cowgol ]; then
    cowgol_ram=1024
    case "$scenario" in
        oled-text|sh1106-text) cowgol_ram=256 ;;
    esac
    python3 "$COWGOL_SOURCE/scripts/compile.py" "$lesson_source/$scenario.cow" \
        --bootstrap-cc "$host_cc" --cc "$host_cc" --profile embedded-console \
        --ram-size "$cowgol_ram" --emit c -I "$lib/bindings/circuit" -I "$lib/bindings/cowgol/cgen" -o "cowgol.c"
fi

for language in $languages; do
    "$cc" -mmcu=atmega328p -DF_CPU=16000000UL -Os -ffunction-sections -fdata-sections \
        -I"$lib" -I"$lib/include" -Dmain=crisp_avr_program -c "$language.c" -o "$language.o"
    "$cc" -mmcu=atmega328p -DF_CPU=16000000UL -Os -ffunction-sections -fdata-sections -Wl,--gc-sections \
        -I"$lib/include" "$language.o" "$examples/main.c" "$core/circuit_api.c" "$core/circuit_text.c" "$@" -o "$out/$language.elf"
    "$objcopy" -O ihex -R .eeprom "$out/$language.elf" "$out/$language.hex"
done
