#!/bin/sh
# SPDX-License-Identifier: MIT
set -eu
: "${1:?Pass an output directory for the micro:bit V2 ELF and HEX images}"
lib=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
example=$lib/examples/circuit/microbit-v2
mkdir -p -- "$1"
scenario=${2:-gpio-motor}
continuous=
case "$scenario" in
    pcf8574-stop|ds3231-stop|mcp3008-stop|bh1750-stop|as5600-stop|ssd1306-stop|bmp280-stop|servo-stop)
        continuous=1
        scenario=${scenario%-stop}
        ;;
esac
programs="button-led l293d"
sources=$example
runtime_define=
matrix_pair=
case "$scenario" in
    gpio-motor) ;;
    gpio-input|gpio-output|gpio|pwm|pwm-stop|gpio-motor-workbench)
        programs=$scenario
        runtime_define="-DCRISP_MICROBIT_NATIVE_LESSON -DCRISP_MICROBIT_BASIC_GPIO"
        ;;
    gpio-peripherals|shift-registers|74hc595|74hc165|seven-segment|tmp36)
        programs=$scenario
        runtime_define=-DCRISP_MICROBIT_GPIO_PERIPHERALS
        ;;
    keypad)
        programs=keypad
        runtime_define=-DCRISP_MICROBIT_KEYPAD
        ;;
    sensor-snapshots)
        programs=sensor-snapshots
        sources=$1/snapshot-source
        mkdir -p -- "$sources"
        runtime_define=-DCRISP_MICROBIT_SENSOR_SNAPSHOTS
        "$lib/tools/prepare-i2c-snapshot-sources.sh" "$sources" 0 1
        # The ACK fixture routes its receipt through the micro:bit UART.
        sed -e 's/PRINT "SENSOR OK"/STATUS%=0: CALL clbsensorreport(STATUS%)/' \
            -e 's/PRINT "SENSOR ERROR"/STATUS%=1: CALL clbsensorreport(STATUS%)/' \
            -e 's/PRINT "SENSOR FAULT -\([789]\)"/STATUS%=-\1: CALL clbsensorreport(STATUS%)/' \
            "$sources/sensor-snapshots-ack.bas" > "$sources/sensor-ack.tmp"
        mv "$sources/sensor-ack.tmp" "$sources/sensor-snapshots-ack.bas"
        ;;
    ds1307|mcp23017|ds1621|adxl345|sht3x)
        programs=$scenario
        sources=$lib/examples/circuit/stm32f030
        runtime_define=-DCRISP_MICROBIT_EXTENDED_I2C
        ;;
    tcs34725|ina219|mpu6050|veml7700|sgp30)
        programs=$scenario
        runtime_define=-DCRISP_MICROBIT_SENSOR_SNAPSHOTS
        ;;
    i2c-peripherals)
        programs=i2c-peripherals
        sources=$1/peripheral-source
        runtime_define=-DCRISP_MICROBIT_I2C_PERIPHERALS
        "$lib/tools/prepare-i2c-peripheral-sources.sh" "$sources" 0 1
        sed -e 's/PRINT "I2C OK"/STATUS%=0: CALL clbi2creport(STATUS%)/' \
            -e 's/PRINT "I2C HELD"/STATUS%=2: CALL clbi2creport(STATUS%)/' \
            -e 's/PRINT "I2C ERROR"/STATUS%=1: CALL clbi2creport(STATUS%)/' \
            "$sources/i2c-peripherals-ack.bas" > "$sources/peripheral-ack.tmp"
        mv "$sources/peripheral-ack.tmp" "$sources/i2c-peripherals-ack.bas"
        ;;
    pcf8574|hd44780|ds3231|mcp4725|at24c02)
        programs=$scenario
        runtime_define=-DCRISP_MICROBIT_I2C_PERIPHERALS
        ;;
    spi-sensors|max7219|max7219-chain|mcp3008|bh1750|as5600|ssd1306)
        programs=$scenario
        runtime_define=-DCRISP_MICROBIT_SPI_SENSORS
        if [ "$scenario" = max7219-chain ]; then matrix_pair=-DCRISP_MAX7219_PAIR; fi
        ;;
    bmp280|lcd20|oled-text|sh1106-text|servo)
        programs=$scenario
        if [ -z "${CRISPBASIC_PROGRAM:-}" ]; then
            if [ "$scenario" = servo ]; then
                sources=$1/servo-source
                mkdir -p "$sources"
                for variant in bas lgo cow p; do
                    sed -e 's/ServoPulse(9,/ServoPulse(8,/g' -e 's/clservopulse 9 /clservopulse 8 /g' \
                        "$lib/examples/circuit/atmega328p/servo.$variant" > "$sources/servo.$variant"
                done
                sed 's/PIN%=9/PIN%=8/g' "$lib/examples/circuit/atmega328p/servo-ack.bas" > "$sources/servo-ack.bas"
            else
                sources=$lib/examples/circuit/stm32f030
            fi
        fi
        case "$scenario" in
            bmp280) runtime_define="-DCRISP_MICROBIT_NATIVE_LESSON -DCRISP_BMP280_FIXED32" ;;
            servo) runtime_define="-DCRISP_MICROBIT_NATIVE_LESSON -DCRISP_MICROBIT_SERVO" ;;
            lcd20) runtime_define="-DCRISP_MICROBIT_NATIVE_LESSON -DCRISP_MICROBIT_I2C_PERIPHERALS" ;;
            oled-text|sh1106-text) runtime_define="-DCRISP_MICROBIT_NATIVE_LESSON -DCRISP_MICROBIT_OLED" ;;
        esac
        ;;
    *)
        echo "Usage: $0 OUTPUT [gpio-motor|gpio-motor-workbench|gpio-input|gpio-output|gpio|pwm|pwm-stop|sensor-snapshots|ds1307|mcp23017|ds1621|adxl345|sht3x|i2c-peripherals|spi-sensors|gpio-peripherals|shift-registers|keypad|bmp280|servo|lcd20|oled-text|sh1106-text|pcf8574|hd44780|ds3231|mcp4725|at24c02|tcs34725|ina219|mpu6050|veml7700|sgp30|max7219|max7219-chain|mcp3008|bh1750|as5600|ssd1306|74hc595|74hc165|seven-segment|tmp36]" >&2
        echo 'Add -stop to pcf8574, ds3231, mcp3008, bh1750, as5600, ssd1306, bmp280 or servo for a continuous lesson.' >&2
        exit 2
        ;;
esac
if [ -n "$continuous" ] && [ -z "${CRISPBASIC_PROGRAM:-}" ]; then
    prepared=$1/continuous-source
    python3 "$lib/tools/prepare-peripheral-stop.py" "$sources" "$prepared" "$scenario"
    sources=$prepared
fi
sources=$(CDPATH= cd -- "$sources" && pwd)
port=$lib/c/ports/microbit-v2
core=$lib/c/core

link_image() {
    source=$1
    output=$2
    shift 2
    if [ "$scenario" != gpio-motor ]; then
        if [ "$runtime_define" = -DCRISP_MICROBIT_GPIO_PERIPHERALS ]; then
            set -- "$port/gpio-circuit.c" "$core/gpio.c" "$core/l293d_circuit.c" "$core/spi_peripherals.c" "$runtime_define" "$@"
        elif [ "$scenario" = keypad ]; then
            set -- "$port/gpio-circuit.c" "$core/gpio.c" "$core/l293d_circuit.c" "$runtime_define" "$@"
        elif [ "$runtime_define" = -DCRISP_MICROBIT_EXTENDED_I2C ]; then
            set -- -DCRISP_I2C_EXTENDED_DEVICES_ONLY "$port/i2c-device-circuit.c" "$core/i2c_peripherals.c" "$core/i2c_sensors.c" "$@"
        elif [ "$runtime_define" = -DCRISP_MICROBIT_SENSOR_SNAPSHOTS ]; then
            set -- "$port/i2c-snapshot-circuit.c" "$core/i2c_sensors.c" "$@"
        elif [ "$runtime_define" = -DCRISP_MICROBIT_SPI_SENSORS ]; then
            set -- "$port/spi-sensor-circuit.c" "$core/spi_peripherals.c" "$core/circuit_devices.c" $matrix_pair "$@"
        elif [ "$scenario" = bmp280 ]; then
            set -- "$port/bmp280-circuit.c" "$core/circuit_devices.c" $runtime_define "$@"
        elif [ "$scenario" = servo ] || [ "$runtime_define" = "-DCRISP_MICROBIT_NATIVE_LESSON -DCRISP_MICROBIT_BASIC_GPIO" ]; then
            set -- "$port/gpio-circuit.c" "$core/gpio.c" "$core/l293d_circuit.c" $runtime_define "$@"
        elif [ "$scenario" = oled-text ] || [ "$scenario" = sh1106-text ]; then
            set -- "$port/oled-circuit.c" "$core/circuit_devices.c" "$core/ssd1306_canvas.c" \
                "$core/ssd1306_circuit.c" "$core/circuit_text.c" $runtime_define "$@"
        elif [ "$scenario" = lcd20 ]; then
            set -- "$port/i2c-peripheral-circuit.c" "$core/hd44780.c" "$core/pcf8574.c" \
                "$core/i2c_peripherals.c" "$core/lcd_circuit.c" "$core/circuit_text.c" $runtime_define "$@"
        else
            set -- "$port/i2c-peripheral-circuit.c" "$core/hd44780.c" "$core/pcf8574.c" \
                "$core/i2c_peripherals.c" "$core/circuit_text.c" "$runtime_define" "$@"
        fi
        set -- "$example/sensor-main.c" "$core/circuit_api.c" "$core/i2c_gpio.c" "$@"
        "${ARM_CC:-arm-none-eabi-gcc}" -std=c99 -mcpu=cortex-m4 -mthumb -Os \
            -ffreestanding -fno-builtin -ffunction-sections -fdata-sections -Wall -Wextra \
            -I "$lib/include" -Dmain=crisp_microbit_program -c "$source" -o "$output.o"
        source=$output.o
    else
        set -- "$port/gpio-circuit.c" "$core/circuit_api.c" "$core/gpio.c" "$core/l293d_circuit.c" "$@"
    fi
    "${ARM_CC:-arm-none-eabi-gcc}" -std=c99 -mcpu=cortex-m4 -mthumb -Os \
        -ffreestanding -fno-builtin -ffunction-sections -fdata-sections -Wall -Wextra \
        -Wl,--gc-sections -T "$example/flash.ld" -I "$lib/include" \
        "$example/startup.c" "$source" "$@" -lgcc -o "$output.elf"
    "${ARM_OBJCOPY:-arm-none-eabi-objcopy}" -O ihex "$output.elf" "$output.hex"
}

if [ "$scenario" = gpio-motor ]; then
    for program in $programs; do
        link_image "$example/$program.c" "$1/$program" -nostdlib -Werror
    done
fi

# The export archive builds just the edited CrispBASIC source.
if [ -n "${CRISPBASIC_PROGRAM:-}" ]; then
    : "${CRISPBASIC:?Set CRISPBASIC to the CrispBASIC compiler}"
    case "$scenario" in
        gpio-motor-workbench|gpio-input|gpio-output|gpio|pwm|pwm-stop|keypad|gpio-peripherals|shift-registers|74hc595|74hc165|seven-segment|tmp36|bmp280|servo|lcd20|oled-text|sh1106-text|ds1307|mcp23017|ds1621|adxl345|sht3x|pcf8574|hd44780|ds3231|mcp4725|at24c02|tcs34725|ina219|mpu6050|veml7700|sgp30|max7219|max7219-chain|mcp3008|bh1750|as5600|ssd1306) ;;
        *) echo "CrispBASIC export is unavailable for $scenario" >&2; exit 2 ;;
    esac
    "$CRISPBASIC" compile "$CRISPBASIC_PROGRAM" --target native --numeric-profile portable-integer \
        --allow-crisplib-circuit --crisplib-circuit-api "$lib/bindings/circuit/basic-native.json" \
        --emit-c -o "$1/crispbasic.c"
    link_image "$1/crispbasic.c" "$1/crispbasic" -nostartfiles --specs=nano.specs --specs=nosys.specs
    exit 0
fi

if [ -n "${CRISPBASIC:-}" ]; then
    mkdir -p -- "$1/crispbasic"
    for program in $programs; do
        output=$1/crispbasic/$program
        "$CRISPBASIC" compile "$sources/$program.bas" --target native --numeric-profile portable-integer \
            --allow-crisplib-circuit --crisplib-circuit-api "$lib/bindings/circuit/basic-native.json" \
            --emit-c -o "$output.c"
        link_image "$output.c" "$output" -nostartfiles --specs=nano.specs --specs=nosys.specs
    done
fi

if [ -n "${LOGOC:-}" ]; then
    mkdir -p -- "$1/logo"
    logo_out=$(CDPATH= cd -- "$1/logo" && pwd)
    logo_compiler=$(command -v "$LOGOC")
    case "$logo_compiler" in /*) ;; *) logo_compiler=$PWD/$logo_compiler ;; esac
    for program in $programs; do
        output=$logo_out/$program
        python3 "$lib/tools/prepare-circuit-logo.py" "$lib/bindings/circuit/peripherals.lgo" "$sources/$program.lgo" > "$output.lgo"
        (cd "$logo_out" && "$logo_compiler" --target c89 "$program.lgo" -o "$program.c")
        link_image "$output.c" "$output" -fno-inline -nostartfiles --specs=nano.specs --specs=nosys.specs
    done
fi

if [ -n "${COWGOL_SOURCE:-}" ]; then
    mkdir -p -- "$1/cowgol"
    host_cc=${COWGOL_HOST_CC:-cc}
    for program in $programs; do
        output=$1/cowgol/$program
        python3 "$COWGOL_SOURCE/scripts/compile.py" "$sources/$program.cow" \
            --bootstrap-cc "$host_cc" --cc "$host_cc" --profile embedded-console \
            --ram-size 1024 --emit c -I "$lib/bindings/circuit" -I "$lib/bindings/cowgol/cgen" -o "$output.c"
        link_image "$output.c" "$output" -nostartfiles --specs=nano.specs --specs=nosys.specs
    done
fi

if [ -n "${ACK:-}" ]; then
    mkdir -p -- "$1/ack-basic" "$1/pascal"
    out=$(CDPATH= cd -- "$1" && pwd)
    ack=$(command -v "$ACK")
    ack_bin=$(dirname "$ack")
    ack_root=${ACKDIR:-$ack_bin/..}
    export ACKDIR="$ack_root"
    work=$(mktemp -d "$out/ack-build.XXXXXXXX")
    trap 'rm -rf "$work"' EXIT
    cd "$work"

    sed -e '/^#/d' -e '/^name cv/,$d' -e 's/0x10000100/0/g' \
        -e 's|{PLATFORMDIR}/boot.o|ack-boot.o|' \
        -e '/(\.bas:{TAIL}=/d' -e '/(\.p:{TAIL}=/d' \
        "$ack_root/share/ack/descr/rp2040" > microbit.descr
    sed -e 's/0x20001000/0x20020000/' -e 's/_stm32_startup/_microbit_startup/' \
        "$lib/examples/circuit/stm32f030/ack-boot.s" > ack-boot.s
    "$ack" -m./microbit.descr -c -o ack-boot.o ack-boot.s
    provider_ld=$example/ack-provider.ld
    if [ "$scenario" != gpio-motor ]; then
        stm=$lib/examples/circuit/stm32f030
        init=crisp_microbit_i2c_init
        case "$scenario" in gpio-motor-workbench|gpio-input|gpio-output|gpio|pwm|pwm-stop|keypad|gpio-peripherals|shift-registers|74hc595|74hc165|seven-segment|tmp36|servo) init=crisp_microbit_gpio_init ;; esac
        sed -e 's/0x0800200/0x0000800/g' \
            -e "s/crisp_stm32f030_circuit_init/$init/g" "$stm/ack-service.s" > ack-provider.s
        sed "s/crisp_stm32f030_circuit_init/$init/g" "$stm/service.c" > sensor-service.c
        provider_ld=$example/sensor-service.ld
        if [ "$runtime_define" = -DCRISP_MICROBIT_GPIO_PERIPHERALS ]; then
            set -- "$port/gpio-circuit.c" "$core/gpio.c" "$core/l293d_circuit.c" "$core/spi_peripherals.c" "$runtime_define"
        elif [ "$scenario" = keypad ]; then
            set -- "$port/gpio-circuit.c" "$core/gpio.c" "$core/l293d_circuit.c" "$runtime_define"
        elif [ "$runtime_define" = -DCRISP_MICROBIT_EXTENDED_I2C ]; then
            set -- -DCRISP_I2C_EXTENDED_DEVICES_ONLY "$port/i2c-device-circuit.c" "$core/i2c_peripherals.c" "$core/i2c_sensors.c"
        elif [ "$runtime_define" = -DCRISP_MICROBIT_SENSOR_SNAPSHOTS ]; then
            set -- "$port/i2c-snapshot-circuit.c" "$core/i2c_sensors.c"
        elif [ "$runtime_define" = -DCRISP_MICROBIT_SPI_SENSORS ]; then
            set -- "$port/spi-sensor-circuit.c" "$core/spi_peripherals.c" "$core/circuit_devices.c" $matrix_pair
        elif [ "$scenario" = bmp280 ]; then
            set -- "$port/bmp280-circuit.c" "$core/circuit_devices.c" $runtime_define
        elif [ "$scenario" = servo ] || [ "$runtime_define" = "-DCRISP_MICROBIT_NATIVE_LESSON -DCRISP_MICROBIT_BASIC_GPIO" ]; then
            set -- "$port/gpio-circuit.c" "$core/gpio.c" "$core/l293d_circuit.c" $runtime_define
        elif [ "$scenario" = oled-text ] || [ "$scenario" = sh1106-text ]; then
            set -- "$port/oled-circuit.c" "$core/circuit_devices.c" "$core/ssd1306_canvas.c" -DCRISP_ACK_SERVICE
        else
            set -- "$port/i2c-peripheral-circuit.c" "$core/hd44780.c" "$core/pcf8574.c" "$core/i2c_peripherals.c"
        fi
        set -- "$stm/service-entry.S" sensor-service.c "$core/i2c_gpio.c" "$@"
    else
        cp "$example/ack-provider.s" ack-provider.s
        set -- "$port/gpio-circuit.c" "$core/gpio.c" "$core/l293d_circuit.c"
    fi
    "$ack" -m./microbit.descr -c -o ack-provider.o ack-provider.s
    circuit_api=$core/circuit_api.c
    basic_api=$lib/bindings/ack/circuit_basic.c
    if [ "$runtime_define" = -DCRISP_MICROBIT_EXTENDED_I2C ]; then
        # The ACK application owns the first 32 KiB of flash.
        case "$scenario" in
            ds1307) names='ds1307(select|setdatetime|sample|field|halted)' ;;
            mcp23017) names='mcp23017(configureport|writeport|readport)|delayms' ;;
            ds1621) names='ds1621(start|sample|halfdegrees|stop)|delayms' ;;
            adxl345) names='adxl345(begin|sample|axis)|delayms' ;;
            sht3x) names='sht3x(sample|centidegrees|hundredthsrh)' ;;
        esac
        for surface in "$circuit_api" "$basic_api"; do
            awk -v names="$names" '
                /^#include/ { print }
                $0 ~ ("^(int|void) clb?(" names ")\\(") { keep=1 }
                keep { print }
                /^}/ { keep=0 }
            ' "$surface" > "$work/selected-$(basename "$surface")"
        done
        circuit_api=$work/selected-circuit_api.c
        basic_api=$work/selected-circuit_basic.c
    fi
    "$ack" -m./microbit.descr -c -I"$lib/include" -o circuit-api.o "$circuit_api"
    case "$scenario" in
        oled-text|sh1106-text)
            # The string-based OLED surface provides these three wrappers.
            awk '
                /^void clb(oledfill|oledshow|sh1106begin)\(/ { skip=1 }
                !skip { print }
                /^}/ { skip=0 }
            ' "$basic_api" > basic-api.c
            basic_api=$PWD/basic-api.c
            ;;
    esac
    "$ack" -m./microbit.descr -c -I"$lib/include" -o circuit-basic.o "$basic_api"
    "$ack" -m./microbit.descr -c $runtime_define -DACK_BASIC -o basic-runtime.o "$example/ack-runtime.c"
    "$ack" -m./microbit.descr -c $runtime_define -o pascal-runtime.o "$example/ack-runtime.c"
    "${ARM_CC:-arm-none-eabi-gcc}" -std=c99 -mcpu=cortex-m4 -mthumb -Os \
        -ffreestanding -fno-builtin -ffunction-sections -fdata-sections -nostdlib -Wl,--gc-sections \
        -T "$provider_ld" -I "$lib/include" "$@" \
        -lgcc -o provider.elf
    "${ARM_OBJCOPY:-arm-none-eabi-objcopy}" -O binary provider.elf provider.bin

    ack_text=
    if [ "$scenario" = i2c-peripherals ] || [ "$scenario" = hd44780 ]; then
        "$ack" -m./microbit.descr -c -I"$lib/include" -o lcd-text.o "$core/circuit_text.c"
        "$ack" -m./microbit.descr -c -I"$lib/include" -o lcd-basic.o "$lib/bindings/ack/circuit_text_basic.c"
        ack_text=lcd-text.o
    fi
    ack_device=
    ack_basic_device=
    case "$scenario" in
        lcd20)
            "$ack" -m./microbit.descr -c -I"$lib/include" -o device.o "$core/lcd_circuit.c"
            "$ack" -m./microbit.descr -c -I"$lib/include" -o device-basic.o "$lib/bindings/ack/lcd.c"
            ack_device=device.o
            ack_basic_device=device-basic.o
            ;;
        oled-text|sh1106-text)
            "$ack" -m./microbit.descr -c -I"$lib/include" -o device.o "$core/ssd1306_circuit.c"
            "$ack" -m./microbit.descr -c -I"$lib/include" -o device-basic.o "$lib/bindings/ack/oled.c"
            ack_device=device.o
            ack_basic_device=device-basic.o
            ;;
    esac
    for program in $programs; do
        basic_text=
        if [ -n "$ack_text" ]; then basic_text=lcd-basic.o; fi
        "$ack" -m./microbit.descr -c.out -o ack-basic.out "$sources/$program-ack.bas" \
            basic-runtime.o circuit-basic.o circuit-api.o ack-provider.o ${ack_text:+"$ack_text"} ${basic_text:+"$basic_text"} $ack_device $ack_basic_device
        # ACK records this source name in its Pascal diagnostics.
        cp "$sources/$program.p" "$program.p"
        "$ack" -m./microbit.descr -c.out -o pascal.out "$program.p" \
            pascal-runtime.o circuit-api.o ack-provider.o ${ack_text:+"$ack_text"} $ack_device
        for language in ack-basic pascal; do
            if [ "$scenario" != gpio-motor ]; then
                end_bss=$("$ack_bin/anm" -n "$language.out" | awk '$NF == "endbss" { print $1 }')
                if [ -z "$end_bss" ] || [ "$((0x$end_bss))" -gt "$((0x20010000))" ]; then
                    echo "ACK application overlaps the reserved provider RAM" >&2
                    exit 1
                fi
            fi
            "$ack_bin/aout2bin" -b 0 -r "$language.out" application.bin
            python3 - application.bin provider.bin "$out/$language/$program.bin" <<'PY'
from pathlib import Path
import sys

app, provider, output = (Path(arg) for arg in sys.argv[1:])
image = app.read_bytes()
if not 0 < len(image) <= 0x8000:
    raise SystemExit('ACK image exceeds the reserved flash region')
output.write_bytes(image.ljust(0x8000, b'\xff') + provider.read_bytes())
PY
            "${ARM_OBJCOPY:-arm-none-eabi-objcopy}" -I binary -O ihex \
                "$out/$language/$program.bin" "$out/$language/$program.hex"
        done
    done
fi
