#!/bin/sh
# SPDX-License-Identifier: MIT
set -eu

if [ "$#" -ne 2 ]; then
    echo "Usage: $0 spi-sensors|sensor-snapshots|i2c-peripherals|lcd20|oled-text|sh1106-text|bmp280|gpio-motor|gpio-input|gpio-output|gpio|pwm|pwm-stop|button-led|servo|gpio-peripherals|shift-registers|74hc595|74hc165|seven-segment|tmp36|keypad|pcf8574|hd44780|ds3231|mcp4725|at24c02|tcs34725|ina219|mpu6050|veml7700|sgp30|max7219|mcp3008|bh1750|as5600|ssd1306 OUTPUT_DIRECTORY" >&2
    echo 'Add -stop to a supported standalone Stop device name for a continuous lesson.' >&2
    exit 2
fi
: "${ACK:?Set ACK to the CP/M-capable ACK executable}"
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
lib=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
examples=$lib/examples/circuit/z80-spi
port=$lib/c/ports/z80-latch
core=$lib/c/core
scenario=$1
continuous=
case "$scenario" in
    pcf8574-stop|ds3231-stop|mcp3008-stop|bh1750-stop|as5600-stop|ssd1306-stop|bmp280-stop|servo-stop)
        continuous=1
        scenario=${scenario%-stop}
        ;;
esac
gpio_fixture=no
case "$scenario" in gpio-peripherals|shift-registers|74hc595|74hc165|seven-segment|tmp36) gpio_fixture=yes ;; esac
case "$scenario" in spi-sensors|sensor-snapshots|i2c-peripherals|lcd20|oled-text|sh1106-text|bmp280|gpio-motor|gpio-input|gpio-output|gpio|pwm|pwm-stop|button-led|servo|gpio-peripherals|shift-registers|74hc595|74hc165|seven-segment|tmp36|keypad|pcf8574|hd44780|ds3231|mcp4725|at24c02|tcs34725|ina219|mpu6050|veml7700|sgp30|max7219|mcp3008|bh1750|as5600|ssd1306) ;; *) echo "Unknown Z80 example: $scenario" >&2; exit 2 ;; esac
mkdir -p "$2"
cd "$2"
out=$(pwd)
work=$(mktemp -d "$out/z80-circuit-build.XXXXXXXX")
trap 'rm -rf "$work"' EXIT
cd "$work"
sources=$examples
case "$scenario" in
    bmp280|servo) sources=$lib/examples/circuit/retro-$scenario ;;
esac
if [ -n "$continuous" ] && [ -z "${CRISPBASIC_PROGRAM:-}" ]; then
    python3 "$lib/tools/prepare-peripheral-stop.py" "$sources" "$work/continuous" "$scenario"
    sources=$work/continuous
fi
display_binding=
display_define=

if [ "$scenario" = sensor-snapshots ]; then
    sources=$out/snapshot-source
    "$lib/tools/prepare-i2c-snapshot-sources.sh" "$sources" 14 15
    # The EM22 Cowgol console uses print/print_nl.
    sed -e '/include "brickwright.coh";/d' \
        -e 's/bw_print_text("SENSOR FAULT");/if actual == -7 then print("SENSOR FAULT -7"); end if;/' \
        -e 's/bw_print_number(actual as int32);/if actual == -8 then print("SENSOR FAULT -8"); end if; if actual == -9 then print("SENSOR FAULT -9"); end if; print_nl();/' \
        -e 's/bw_print_text("SENSOR ERROR");/print("SENSOR ERROR"); print_nl();/' \
        -e 's/bw_print_text("SENSOR OK");/print("SENSOR OK"); print_nl();/' \
        "$sources/$scenario.cow" > snapshots.cow
    mv snapshots.cow "$sources/$scenario.cow"

    names='tcs34725|ina219|mpu6050|veml7700|sgp30'
    count=36
    logo_source=$examples/$scenario.lgo
    report=$examples/sensor-report.c
elif [ "$scenario" = tcs34725 ] || [ "$scenario" = ina219 ] ||
     [ "$scenario" = mpu6050 ] || [ "$scenario" = veml7700 ] || [ "$scenario" = sgp30 ]; then
    names=$scenario
    case "$scenario" in
        tcs34725) count=8 ;;
        ina219) count=8 ;;
        veml7700) count=5 ;;
        mpu6050) count=12 ;;
        sgp30) count=3 ;;
    esac
    logo_source=$sources/$scenario.lgo
    report=$examples/sensor-report.c
elif [ "$scenario" = max7219 ] || [ "$scenario" = mcp3008 ] ||
     [ "$scenario" = bh1750 ] || [ "$scenario" = as5600 ] || [ "$scenario" = ssd1306 ]; then
    case "$scenario" in
        max7219) names='matrix'; count=8 ;;
        mcp3008) names='adc(select|readsingle|readdifferential|readmillivolts)[(]'; count=4 ;;
        bh1750) names='light'; count=6 ;;
        as5600) names='angle'; count=7 ;;
        ssd1306) names='oledpage'; count=2 ;;
    esac
    logo_source=$sources/$scenario.lgo
    report=$examples/bus-report.c
elif [ "$scenario" = i2c-peripherals ]; then
    sources=$out/peripheral-source
    "$lib/tools/prepare-z80-i2c-sources.sh" "$sources"
    names='(pcf8574(read|write)|delayms|lcd16(begin|clear|cursor|put)|lcd(capture|restore)|rtc(setsecond|readclock|second|temperaturecode)|dac(write|read|writemillivolts)|eeprom(writebyte|readbyte))[(]'
    count=18
    logo_source=$sources/$scenario.lgo
    report=$examples/peripheral-console.c
    sed '/^void clboledtext(/,$d' "$lib/bindings/ack/circuit_text_basic.c" > circuit_text_basic.c
elif [ "$scenario" = pcf8574 ] || [ "$scenario" = hd44780 ] ||
     [ "$scenario" = ds3231 ] || [ "$scenario" = mcp4725 ] || [ "$scenario" = at24c02 ]; then
    case "$scenario" in
        pcf8574) names='pcf8574(read|write|pin|setlatchpin|updatelatch)[(]'; count=5 ;;
        hd44780) names='(lcd16(begin|clear|cursor|put)|lcd(capture|restore))[(]'; count=6 ;;
        ds3231) names='rtc(setsecond|readclock|second)[(]'; count=3 ;;
        mcp4725) names='dac(write|read|writemillivolts)[(]'; count=3 ;;
        at24c02) names='eeprom(writebyte|readbyte)[(]'; count=2 ;;
    esac
    logo_source=$sources/$scenario.lgo
    report=$examples/peripheral-console.c
    if [ "$scenario" = hd44780 ] && [ -z "${CRISPBASIC_PROGRAM:-}" ]; then
        sed '/^void clboledtext(/,$d' "$lib/bindings/ack/circuit_text_basic.c" > circuit_text_basic.c
    fi
elif [ "$scenario" = lcd20 ] || [ "$scenario" = oled-text ] || [ "$scenario" = sh1106-text ]; then
    sources=$lib/examples/circuit/via-i2c
    logo_source=$sources/$scenario.lgo
    report=$examples/peripheral-console.c
    if [ "$scenario" = lcd20 ]; then
        names='(lcd20(begin|clear|cursor)|lcd16put)[(]'
        count=4
        display_binding=$lib/bindings/ack/lcd.c
        display_define=-DCRISP_LCD20_EXAMPLE
    else
        names='(ssd1306begin|sh1106begin|oled(fill|glyph|show)|lcd16put)[(]'
        count=6
        display_binding=$lib/bindings/ack/oled.c
        display_define=-DCRISP_OLED_TEXT_EXAMPLE
    fi
    if [ -z "${CRISPBASIC_PROGRAM:-}" ]; then
        sed -e '/include "brickwright.coh";/d' -e 's/bw_print_text(\(.*\));/print(\1); print_nl();/' \
            "$sources/$scenario.cow" > display.cow
    fi
elif [ "$scenario" = bmp280 ]; then
    names='bmp280(begin|sample|temperaturecode|pressure|temperaturetenthsc|pressuretenthshpa)[(]'
    count=6
    logo_source=$sources/$scenario.lgo
    report=$examples/sensor-report.c
    if [ -z "${CRISPBASIC_PROGRAM:-}" ]; then
        sed -e '/include "brickwright.coh";/d' -e 's/bw_print_text(\(.*\));/print(\1); print_nl();/' \
            "$sources/$scenario.cow" > bmp280.cow
    fi
elif [ "$scenario" = servo ]; then
    names='servopulse[(]'
    count=1
    logo_source=$sources/$scenario.lgo
    if [ -z "${CRISPBASIC_PROGRAM:-}" ]; then
        sed -e '/include "brickwright.coh";/d' -e 's/bw_print_text(\(.*\));/print(\1); print_nl();/' \
            "$sources/$scenario.cow" > servo.cow
    fi
elif [ "$scenario" = gpio-motor ]; then
    names='(gpio(input|output|read|write)|buttondebounce|ledpulse|delayms|motor(begin|forward|reverse|coast|brake))[(]'
    count=12
    logo_source=$sources/$scenario.lgo
elif [ "$scenario" = gpio-input ] || [ "$scenario" = gpio-output ] ||
     [ "$scenario" = gpio ] || [ "$scenario" = pwm ] || [ "$scenario" = pwm-stop ] ||
     [ "$scenario" = button-led ]; then
    if [ "$scenario" = button-led ] && [ -z "${CRISPBASIC_PROGRAM:-}" ]; then
        sources=$work/continuous
        python3 "$lib/tools/prepare-continuous-button.py" "$examples" "$sources"
    fi
    names='(gpio(input|output|read|write)|button(debounce|poll|ispressed|event)|ledpulse|delayms)[(]'
    count=10
    logo_source=$sources/$scenario.lgo
    report=$examples/gpio-report.c
elif [ "$gpio_fixture" = yes ] || [ "$scenario" = keypad ]; then
    if [ "$gpio_fixture" = yes ]; then
        names='(shift595(write|setoutput)|shift165(read|input)|segment595(digit|clear|show)|adc(select|readmillivolts)|tmp36(millivolts|temperature|frommillivolts)|delayms)[(]'
        count=13
    else
        names='(keypad4(scan|debounce|stablekey|pressedkey|releasedkey|keyascii)|delayms)[(]'
        count=7
    fi
    logo_source=$sources/$scenario.lgo
    report=
    case "$scenario" in 74hc595|74hc165|seven-segment|tmp36) report=$examples/bus-report.c ;; esac
fi

if [ "$scenario" != spi-sensors ]; then
    # Keep only this fixture family when linking with ACK's whole-object linker.
    slice_bindings() {
        for source do
            awk -v names="$names" -v expected="$count" '
                /^#include/ { print }
                $0 ~ ("^(int|void) clb?(" names ")") { keep=1; count++ }
                keep { print }
                /^}/ { keep=0 }
                END { if (count != expected || keep) exit 1 }
            ' "$source" > "${source##*/}"
        done
    }
    slice_bindings "$core/circuit_api.c"
fi

if [ "$scenario" != spi-sensors ] && { [ "$mode" = all ] || [ "$mode" = ack ]; } &&
    [ -z "$display_binding" ]; then
    slice_bindings "$lib/bindings/ack/circuit_basic.c"
fi
if [ "$scenario" != spi-sensors ] && { [ "$mode" = all ] || [ "$mode" = logo ]; }; then
    # Retain exactly the public Logo procedures this CP/M lesson calls.
    awk '
        NR == FNR {
            for (i = 1; i < NF; i++) {
                if ($i ~ /^\(?cl[a-z0-9]+\)?$/) {
                    name = $i; sub(/^\(/, "", name)
                    sub(/\)$/, "", name)
                    used[name] = 1
                }
            }
            next
        }
        /^to / { keep=($2 in used) }
        keep { print }
        /^end$/ && keep { print ""; keep=0 }
    ' "$logo_source" "$lib/bindings/circuit/peripherals.lgo" > logo.lgo
    cat "$logo_source" >> logo.lgo
fi

cpm_circuit() {
    case "$scenario" in
        spi-sensors)
            set -- -DCRISP_I2C_DISPLAY_SENSORS_ONLY "$@" "$port/spi-sensor-circuit.c" \
                "$port/spi-i80.s" "$core/i2c_gpio.c" "$core/spi_peripherals.c" "$core/circuit_devices.c"
            ;;
        max7219|mcp3008|bh1750|as5600|ssd1306)
            set -- -DCRISP_I2C_DISPLAY_SENSORS_ONLY "$@" "$port/spi-sensor-circuit.c" \
                "$port/spi-i80.s" "$core/i2c_gpio.c" "$core/spi_peripherals.c" "$core/circuit_devices.c" \
                "$work/circuit_api.c"
            ;;
        i2c-peripherals|pcf8574|hd44780|ds3231|mcp4725|at24c02)
            set -- -DCRISP_CIRCUIT_LCD_TEXT_ONLY "$@" "$port/i2c-peripheral-circuit.c" "$port/i2c-i80.s" \
                "$core/hd44780.c" "$core/pcf8574.c" "$core/i2c_peripherals.c" \
                "$work/circuit_api.c"
            if [ "$scenario" = i2c-peripherals ] || [ "$scenario" = hd44780 ]; then
                set -- "$@" "$core/circuit_text.c"
            fi
            ;;
        lcd20)
            set -- -DCRISP_CIRCUIT_LCD_TEXT_ONLY -DCRISP_LCD20_EXAMPLE "$@" \
                "$port/i2c-peripheral-circuit.c" "$port/i2c-i80.s" \
                "$core/hd44780.c" "$core/pcf8574.c" "$core/i2c_peripherals.c" "$core/lcd_circuit.c" \
                "$work/circuit_api.c" "$core/circuit_text.c"
            ;;
        oled-text|sh1106-text)
            set -- "$display_define" -DCRISP_I2C_DISPLAY_SENSORS_ONLY "$@" \
                "$port/oled-circuit.c" "$port/i2c-i80.s" "$core/i2c_gpio.c" "$core/circuit_devices.c" \
                "$core/ssd1306_canvas.c" "$core/ssd1306_circuit.c" "$work/circuit_api.c" "$core/circuit_text.c"
            ;;
        bmp280)
            set -- -DCRISP_BMP280_ONLY -DCRISP_BMP280_FIXED32 "$@" "$port/bmp280-circuit.c" \
                "$port/i2c-i80.s" "$core/circuit_devices.c" "$work/circuit_api.c"
            ;;
        servo)
            set -- -DCRISP_Z80_SERVO "$@" "$port/basic-gpio-circuit.c" "$core/gpio.c" "$work/circuit_api.c" "$port/servo-i80.s"
            ;;
        gpio-motor)
            set -- -DCRISP_Z80_GPIO_MOTOR "$@" "$port/basic-gpio-circuit.c" "$port/l293d.c" "$core/gpio.c" "$work/circuit_api.c"
            ;;
        gpio-input|gpio-output|gpio|pwm|pwm-stop|button-led)
            set -- "$@" "$port/basic-gpio-circuit.c" "$core/gpio.c" "$work/circuit_api.c"
            ;;
        gpio-peripherals|shift-registers|74hc595|74hc165|seven-segment|tmp36)
            set -- "$@" "$port/gpio-peripherals-circuit.c" "$port/spi-i80.s" \
                "$core/spi_peripherals.c" "$work/circuit_api.c"
            ;;
        keypad)
            set -- -DCRISP_Z80_KEYPAD "$@" "$port/gpio-peripherals-circuit.c" "$work/circuit_api.c"
            ;;
        sensor-snapshots|tcs34725|ina219|mpu6050|veml7700|sgp30)
            set -- "$@" "$port/i2c-snapshot-circuit.c" "$port/i2c-i80.s" "$core/i2c_sensors.c" "$work/circuit_api.c"
            ;;
    esac
    "$ACK" -mcpm -O -I"$lib" -I"$lib/include" -DCRISP_I2C_GPIO_CPU_PACES_PINS \
        "$@" "$port/i80.s"
}

if [ -n "${CRISPBASIC_PROGRAM:-}" ]; then
    "$CRISPBASIC" compile "$CRISPBASIC_PROGRAM" --target cpm8080 --allow-crisplib-circuit \
        --crisplib-circuit-api "$lib/bindings/circuit/basic-native.json" --emit-c -o crispbasic.c
    cpm_circuit -ansi -Dmain=crisp_program_main crispbasic.c "$examples/cpm-example-stack.s" -o "$out/crispbasic.com"
    exit 0
fi

if [ "$mode" = all ] || [ "$mode" = logo ]; then
    if [ "$scenario" = spi-sensors ]; then
        cp "$sources/$scenario.lgo" logo.lgo
    fi
    "$LOGOC" --target c89 logo.lgo -o logo.c
fi

if [ "$mode" = all ] || [ "$mode" = ack ]; then
    # ACK names temporary objects after their source basename and includes
    # the Pascal source name in diagnostics. Use fixed, local filenames.
    cp "$sources/$scenario-ack.bas" lesson.bas
    cp "$sources/$scenario.p" lesson.p
    if [ "$scenario" != spi-sensors ]; then
        set --
        if [ -f "$work/circuit_text_basic.c" ]; then
            set -- "$work/circuit_text_basic.c" -I"$lib/bindings/ack"
        fi
        if [ -n "$display_binding" ]; then
            cpm_circuit -.bas lesson.bas "$display_binding" -o "$out/ack-basic.com"
        else
            cpm_circuit -.bas lesson.bas "$work/circuit_basic.c" "$@" -o "$out/ack-basic.com"
        fi
        set --
        if [ -f "$work/circuit_text_basic.c" ] || [ -n "$display_binding" ]; then
            set -- "$examples/pascal-array.c"
        fi
        cpm_circuit -.p lesson.p ${report:+"$report"} "$@" -o "$out/pascal.com"
    else
        cpm_circuit -.bas lesson.bas -o "$out/ack-basic.com"
        cpm_circuit -.p lesson.p -o "$out/pascal.com"
    fi
fi
[ "$mode" != ack ] || exit 0
if [ "$mode" = all ]; then
    if [ "$scenario" != spi-sensors ]; then
        "$CRISPBASIC" compile "$sources/$scenario.bas" --target cpm8080 --allow-crisplib-circuit \
            --crisplib-circuit-api "$lib/bindings/circuit/basic-native.json" --emit-c -o crispbasic.c
    else
        "$CRISPBASIC" compile "$sources/$scenario.bas" --target cpm8080 --allow-crisplib-circuit --emit-c -o crispbasic.c
    fi
fi

mkdir provider
cd provider
cpm_circuit -c
if [ "$mode" = all ] || [ "$mode" = cowgol ]; then
    cowgol_program=$sources/$scenario.cow
    if [ -n "$display_binding" ]; then cowgol_program=$work/display.cow; fi
    if [ "$scenario" = servo ] || [ "$scenario" = bmp280 ]; then cowgol_program=$work/$scenario.cow; fi
    set --
    for file in ./*.o; do
        set -- "$@" --link "$file"
    done
    python3 "$COWGOL_SOURCE/scripts/build-em.py" --model em22 --target cpm --ack "$ACK" -O \
        -I "$lib/bindings/cowgol/em22" -I "$lib/bindings/circuit" "$@" -o "$out/cowgol.com" "$cowgol_program"
fi
case "$mode" in
    all) consumers="crispbasic logo" ;;
    logo) consumers=logo ;;
    cowgol) exit 0 ;;
esac

cd "$work"
for consumer in $consumers; do
    set --
    if [ "$consumer" = logo ] && { [ -f "$work/circuit_text_basic.c" ] || [ -n "$display_binding" ]; }; then
        set -- -Dfputs=crisp_logo_fputs -Dfputc=crisp_logo_fputc
        # The console interposer itself calls ACK's original stdio functions.
        "$ACK" -mcpm -O -ansi ${display_define:+"$display_define"} -c "$report" -o peripheral-console.o
        set -- "$@" peripheral-console.o
    fi
    "$ACK" -mcpm -O -ansi -Dmain=crisp_program_main -I"$lib" -I"$lib/include" \
        "$consumer.c" "$@" "$examples/cpm-example-stack.s" provider/*.o -o "$out/$consumer.com"
done
