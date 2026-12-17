#!/bin/sh
# SPDX-License-Identifier: MIT
set -eu

if [ "$#" -lt 1 ] || [ "$#" -gt 2 ]; then
    echo "Usage: $0 OUTPUT_DIRECTORY [peripherals|sensor-snapshots|spi-sensors|lcd20|oled-text|sh1106-text|bmp280|pcf8574|hd44780|ds3231|mcp4725|at24c02|tcs34725|ina219|mpu6050|veml7700|sgp30|max7219|mcp3008|bh1750|as5600|ssd1306]" >&2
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
    case "${2:-}" in
        peripherals|sensor-snapshots|spi-sensors|lcd20|oled-text|sh1106-text|bmp280|pcf8574|hd44780|ds3231|mcp4725|at24c02|tcs34725|ina219|mpu6050|veml7700|sgp30|max7219|mcp3008|bh1750|as5600|ssd1306) ;;
        *) echo "CrispBASIC source builds require a W65C22 firmware profile with editable source support." >&2; exit 2 ;;
    esac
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
if [ "$mode" = all ] || [ "$mode" = ack ]; then
    : "${ACK:?Set ACK to the eater65c02-capable ACK executable}"
    : "${ACK_EATER_DESCR:?Set ACK_EATER_DESCR to the installed ACK eater65c02 descriptor}"
fi

lib=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
examples=$lib/examples/circuit/via-i2c
port=$lib/c/ports/w65c22
core=$lib/c/core
cowgol_host_cc=${COWGOL_HOST_CC:-cc}
program=${2:-peripherals}
continuous=
case "$program" in
    pcf8574-stop|ds3231-stop|mcp3008-stop|bh1750-stop|as5600-stop|ssd1306-stop|bmp280-stop)
        continuous=1
        program=${program%-stop}
        ;;
esac
mkdir -p "$1"
cd "$1"
out=$(pwd)
work=$(mktemp -d "$out/w65c22-i2c-build.XXXXXXXX")
trap 'rm -rf "$work"' EXIT
cd "$work"
trap 'rm -rf "$work"' EXIT
display_define=
compact_devices=
lesson_source=$examples
display_binding=
lcd_text_only=
standalone_names=
case "$program" in
    lcd20)
        display_define=-DCRISP_LCD20_EXAMPLE
        display_binding=$lib/bindings/ack/lcd.c
        set -- "$port/i2c-circuit.c" "$core/i2c_peripherals.c" "$core/pcf8574.c" "$core/hd44780.c" \
            "$core/lcd_circuit.c"
        ;;
    oled-text|sh1106-text)
        display_define=-DCRISP_OLED_TEXT_EXAMPLE
        display_binding=$lib/bindings/ack/oled.c
        compact_devices=-DCRISP_I2C_DISPLAY_SENSORS_ONLY
        set -- "$port/oled-circuit.c" "$core/circuit_devices.c" "$core/i2c_gpio.c" \
            "$core/ssd1306_canvas.c" "$core/ssd1306_circuit.c"
        ;;
    bmp280)
        lesson_source=$lib/examples/circuit/retro-bmp280
        standalone_names='bmp280(begin|sample|temperaturecode|pressure|temperaturetenthsc|pressuretenthshpa)'
        set -- -DCRISP_BMP280_ONLY -DCRISP_BMP280_FIXED32 "$port/bmp280-circuit.c" "$core/circuit_devices.c"
        ;;
    pcf8574|hd44780|ds3231|mcp4725|at24c02)
        set -- "$port/i2c-circuit.c" "$core/i2c_peripherals.c" "$core/pcf8574.c" "$core/hd44780.c"
        case "$program" in
            pcf8574) standalone_names='pcf8574(read|write|pin|setlatchpin|updatelatch)' ;;
            hd44780)
                standalone_names='lcd16(begin|clear|cursor|put)|lcd(capture|restore)'
                display_define=-DCRISP_LCD16_EXAMPLE
                lcd_text_only=-DCRISP_CIRCUIT_LCD_TEXT_ONLY
                ;;
            ds3231) standalone_names='rtc(setsecond|readclock|second)' ;;
            mcp4725) standalone_names='dac(read|write|writemillivolts)' ;;
            at24c02) standalone_names='eeprom(readbyte|writebyte)' ;;
        esac
        ;;
    peripherals)
        set -- "$port/i2c-circuit.c" "$core/i2c_peripherals.c" "$core/pcf8574.c" "$core/hd44780.c"
        ;;
    tcs34725|ina219|mpu6050|veml7700|sgp30)
        standalone_names="${program}[a-z]+"
        set -- "$port/i2c-sensor-circuit.c" "$core/i2c_sensors.c"
        ;;
    sensor-snapshots)
        standalone_names='(tcs34725|ina219|mpu6050|veml7700|sgp30)[a-z]+'
        set -- "$port/i2c-sensor-circuit.c" "$core/i2c_sensors.c"
        ;;
    spi-sensors|max7219|mcp3008|bh1750|as5600|ssd1306)
        case "$program" in
            max7219) standalone_names='matrix[a-z]+' ;;
            mcp3008) standalone_names='adc(select|readsingle|readdifferential|readmillivolts)' ;;
            bh1750) standalone_names='light[a-z]+' ;;
            as5600) standalone_names='angle[a-z]+' ;;
            ssd1306) standalone_names='oledpage[a-z]+' ;;
        esac
        spi_define=-DCRISP_VIA_SPI
        compact_devices=-DCRISP_I2C_DISPLAY_SENSORS_ONLY
        ack_spi_assembly=spi-transfer-ack.s
        mos_spi_assembly=$port/spi-transfer.S
        "$cowgol_host_cc" -E -P -x assembler-with-cpp -DCRISP_VIA_ACK_T2 -DCRISP_VIA_BASE=0x7ff0 \
            "$port/spi-transfer.S" -o "$ack_spi_assembly"
        set -- "$port/spi-sensor-circuit.c" "$port/spi.c" "$core/circuit_devices.c" "$core/spi_peripherals.c"
        ;;
    *)
        echo "Unknown W65C22 I2C example: $program" >&2
        exit 2
        ;;
esac
if [ -n "$continuous" ] && [ -z "${CRISPBASIC_PROGRAM:-}" ]; then
    python3 "$lib/tools/prepare-peripheral-stop.py" "$lesson_source" "$work/continuous" "$program"
    lesson_source=$work/continuous
fi
set -- "$port/i2c.c" "$@"
case "$mode" in
    all) languages="crispbasic logo cowgol" ;;
    *) languages=$mode ;;
esac
basic_api=
if [ -n "$display_binding$standalone_names" ]; then basic_api=$lib/bindings/circuit/basic-native.json; fi
if [ "$mode" = all ] || [ "$mode" = ack ]; then
    # Place initialized RAM after the larger I²C program in the ACK ROM.
    sed 's/-b7:0xF000/-b7:0xFC00/' "$ACK_EATER_DESCR" > via65c02
    "$cowgol_host_cc" -E -P -x assembler-with-cpp -DCRISP_VIA_ACK_T2 -DCRISP_VIA_BASE=0x7ff0 \
        ${spi_define:+"$spi_define"} "$port/i2c-transfer.S" -o i2c-transfer-ack.s
    ack_via() {
        "$ACK" -m./via65c02 -ansi -O2 -DCRISP_VIA_BASE=0x7ff0 -DCRISP_VIA_ACK_T2 -DCRISP_VIA_FAST_I2C \
            ${spi_define:+"$spi_define"} ${compact_devices:+"$compact_devices"} ${display_define:+"$display_define"} \
            -I"$lib/include" "$@" "$port/t2-gpascal.s" i2c-transfer-ack.s \
            ${ack_spi_assembly:+"$ack_spi_assembly"}
    }
    # Older ACK BASIC lexers end a REM statement at a colon.
    sed 's/^\([0-9][0-9]* REM SPDX-License-Identifier\): MIT$/\1 MIT/' \
        "$lesson_source/$program-ack.bas" > fixture.bas
    pascal_source=$examples/$program.p
    if [ -n "$standalone_names" ]; then
        pascal_source=$lesson_source/$program.p
    fi
    cp "$pascal_source" fixture.p
    # The named LCD calls use the device binding instead of the generic CALL.
    if [ -n "$standalone_names" ]; then
        for binding in "$core/circuit_api.c" "$lib/bindings/ack/circuit_basic.c"; do
            awk -v names="$standalone_names" '
                /^#include/ { print }
                $0 ~ ("^(int|void) clb?(" names ")\\(") { keep=1 }
                keep { print }
                /^}/ { keep=0 }
            ' "$binding" > "${binding##*/}"
        done
        ack_text=
        text_core=
        pascal_array=
        pascal_report=
        if [ "$program" = hd44780 ]; then
            ack_text=lcd-text-basic.c
            text_core=$core/circuit_text.c
            pascal_array=$lib/examples/circuit/z80-spi/pascal-array.c
            sed '/^void clboledtext(/,$d' "$lib/bindings/ack/circuit_text_basic.c" > "$ack_text"
        fi
        case "$program" in
            sensor-snapshots|tcs34725|ina219|mpu6050|veml7700|sgp30) pascal_report=$examples/sensor-console.c ;;
            max7219|mcp3008|bh1750|as5600|ssd1306) pascal_report=$examples/bus-console.c ;;
        esac
        if [ "$program" = bmp280 ]; then
            sed 's/^void via_sensor_report(/void sensorreport(/' "$examples/sensor-console.c" > sensor-report.c
            pascal_report=$PWD/sensor-report.c
        fi
        ack_via -.bas -DCRISP_W65C22_I2C -I"$lib/bindings/ack" fixture.bas \
            "$lib/examples/circuit/via-ack-basic-console.c" "$port/ack-basic.c" circuit_api.c circuit_basic.c \
            ${lcd_text_only:+"$lcd_text_only"} ${text_core:+"$text_core"} ${ack_text:+"$ack_text"} "$@" -o "$out/ack-basic.rom"
        ack_via -.p fixture.p "$examples/pascal-console.c" circuit_api.c \
            ${lcd_text_only:+"$lcd_text_only"} ${text_core:+"$text_core"} ${pascal_array:+"$pascal_array"} ${pascal_report:+"$pascal_report"} "$@" -o "$out/pascal.rom"
    elif [ -n "$display_binding" ]; then
        ack_via -.bas fixture.bas "$lib/examples/circuit/via-ack-basic-console.c" \
            "$display_binding" "$@" -o "$out/ack-basic.rom"
        ack_via -.p fixture.p "$examples/pascal-console.c" \
            "$lib/examples/circuit/z80-spi/pascal-array.c" "$@" -o "$out/pascal.rom"
    else
        ack_via -.bas -DCRISP_W65C22_I2C fixture.bas \
            "$lib/examples/circuit/via-ack-basic-console.c" "$port/ack-basic.c" "$@" -o "$out/ack-basic.rom"
        ack_via -.p fixture.p "$examples/pascal-console.c" "$@" -o "$out/pascal.rom"
    fi
fi
[ "$mode" != ack ] || exit 0
if [ "$mode" = all ] || [ "$mode" = logo ]; then
    if [ -n "$standalone_names" ]; then
        awk -v names="$standalone_names" -v program="$program" '
            NR == FNR {
                for (i = 1; i <= NF; ++i) {
                    word = $i
                    gsub(/[^a-zA-Z0-9]/, "", word)
                    used[tolower(word)] = 1
                }
                next
            }
            $0 ~ ("^to cl(" names ")( |$)") { keep = program != "sensor-snapshots" || used[$2] }
            keep { print }
            /^end$/ && keep { print ""; keep=0 }
        ' "$lesson_source/$program.lgo" "$lib/bindings/circuit/peripherals.lgo" > logo.lgo
        cat "$lesson_source/$program.lgo" >> logo.lgo
        logo_source=logo.lgo
    elif [ -n "$display_binding" ]; then
        awk -v names='cllcd(20|capture|restore)|clssd1306begin|clsh1106begin|cloled(fill|show)' '
            $0 ~ ("^to (" names ")") { keep=1 }
            keep { print }
            /^end$/ && keep { print ""; keep=0 }
        ' "$lib/bindings/circuit/peripherals.lgo" > logo.lgo
        cat "$lesson_source/$program.lgo" >> logo.lgo
        logo_source=logo.lgo
    else
        logo_source=$program.lgo
        cp "$examples/$program.lgo" "$logo_source"
    fi
    "$LOGOC" --target c89 "$logo_source" -o logo.c
fi
if [ "$mode" = all ] || [ "$mode" = cowgol ]; then
    python3 "$COWGOL_SOURCE/scripts/compile.py" "$lesson_source/$program.cow" \
        --bootstrap-cc "$cowgol_host_cc" --cc "$cowgol_host_cc" --profile embedded-console \
        --ram-size 1024 --emit c -I "$lib/bindings/cowgol/cgen" -I "$lib/bindings/circuit" -o cowgol.c
fi

if [ "$program" = lcd20 ]; then lcd_text_only=-DCRISP_CIRCUIT_LCD_TEXT_ONLY; fi
if [ -n "$basic_api" ]; then
    set -- "$@" "$core/circuit_api.c" "$core/circuit_text.c"
fi
if [ "$mode" = all ] || [ "$mode" = crispbasic ]; then
    if [ -n "$basic_api" ]; then
        "$CRISPBASIC" compile "${CRISPBASIC_PROGRAM:-$lesson_source/$program.bas}" --target eater6502 \
            --allow-crisplib-circuit --crisplib-circuit-api "$basic_api" --emit-c -o crispbasic.c
    else
        "$CRISPBASIC" compile "${CRISPBASIC_PROGRAM:-$examples/$program.bas}" --target eater6502 \
            --allow-crisplib-circuit --emit-c -o crispbasic.c
    fi
fi
for language in $languages; do
    optimization=-Os
    # Keep the named Logo sensor example within the Eater ROM.
    if [ "$program:$language" = sensor-snapshots:logo ]; then optimization=-Oz; fi
    "$MOS_EATER_CLANG" "$optimization" -I"$lib" -I"$lib/include" -Dmain=crisp_i2c_program \
        -c "$language.c" -o "$language.o"
    "$MOS_EATER_CLANG" "$optimization" -I"$lib/include" -DCRISP_VIA_FAST_I2C -DCRISP_VIA_BASE=0x6000 \
        ${spi_define:+"$spi_define"} ${mos_spi_assembly:+"$mos_spi_assembly"} \
        ${compact_devices:+"$compact_devices"} ${display_define:+"$display_define"} ${lcd_text_only:+"$lcd_text_only"} \
        "$language.o" "$examples/main.c" "$port/i2c-transfer.S" \
        "$lib/examples/circuit/via-llvm-mos-console.c" "$@" -o "$out/$language.rom"
done
