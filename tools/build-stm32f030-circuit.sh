#!/bin/sh
# SPDX-License-Identifier: MIT
set -eu

if [ "$#" -lt 2 ] || [ "$#" -gt 3 ]; then
    echo "Usage: $0 spi-sensors|gpio-motor|gpio-input|gpio-output|gpio|pwm|pwm-stop|button-led|i2c-peripherals|sensor-snapshots|ds1307|mcp23017|ds1621|adxl345|sht3x|tcs34725|lcd20|l293d|bmp280|servo|oled-text|sh1106-text|gpio-peripherals|shift-registers|keypad|pcf8574|hd44780|ds3231|ds3231-calendar|mcp4725|at24c02|at24c02-block|ina219|mpu6050|veml7700|sgp30|bh1750|max7219|max7219-chain|mcp3008|as5600|ssd1306|74hc595|74hc165|seven-segment|tmp36 OUTPUT_DIRECTORY [stm32f030|stm32g030]" >&2
    echo 'Add -stop to pcf8574, ds3231, mcp3008, bh1750, as5600, ssd1306, bmp280 or servo for a continuous lesson.' >&2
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
cc=${ARM_CC:-arm-none-eabi-gcc}
objcopy=${ARM_OBJCOPY:-arm-none-eabi-objcopy}
host_cc=${COWGOL_HOST_CC:-cc}
lib=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
examples=$lib/examples/circuit/stm32f030
port=$lib/c/ports/stm32f030
core=$lib/c/core
scenario=$1
continuous=
case "$scenario" in
    pcf8574-stop|ds3231-stop|mcp3008-stop|bh1750-stop|as5600-stop|ssd1306-stop|bmp280-stop|servo-stop)
        continuous=1
        scenario=${scenario%-stop}
        ;;
esac
device=${3:-stm32f030}
case "$device" in
    stm32f030)
        cpu=cortex-m0
        device_define=-DCRISP_STM32F030
        flash_symbol=stm32_f030
        stack_top=0x20001000
        ;;
    stm32g030)
        cpu=cortex-m0plus
        device_define=-DCRISP_STM32G030
        flash_symbol=stm32_g030
        stack_top=0x20002000
        ;;
    *)
        echo "Unsupported STM32 device: $device" >&2
        exit 2
        ;;
esac
mkdir -p "$2"
cd "$2"
out=$(pwd)
work=$(mktemp -d "$out/$device-build.XXXXXXXX")
cd "$work"

service_flags=
peripheral_names=
ack_ram=2560
matrix_pair=
case "$scenario" in
    oled-text|sh1106-text)
        example_define=-DCRISP_SSD1306_CANVAS_EXAMPLE
        service_flags="-DCRISP_ACK_SERVICE -Wl,--defsym=crisp_oled_service=1"
        ack_ram=2176
        set -- "$port/ssd1306-circuit.c" "$core/i2c_gpio.c" "$core/circuit_devices.c" \
            "$core/ssd1306_canvas.c"
        ;;
    bmp280)
        example_define=-DCRISP_BMP280_FIXED32
        peripheral_names='bmp280(begin|sample|temperaturecode|pressure|temperaturetenthsc|pressuretenthshpa)'
        set -- "$port/bmp280-circuit.c" "$core/i2c_gpio.c" "$core/circuit_devices.c"
        ;;
    ds1307|mcp23017|ds1621|adxl345|sht3x)
        example_define=-DCRISP_SENSOR_SNAPSHOTS_EXAMPLE
        case "$scenario" in
            ds1307) peripheral_names='ds1307(select|setdatetime|sample|field|halted)' ;;
            mcp23017) peripheral_names='mcp23017(configureport|writeport|readport)|delayms' ;;
            ds1621) peripheral_names='ds1621(start|sample|halfdegrees|stop)|delayms' ;;
            adxl345) peripheral_names='adxl345(begin|sample|axis)|delayms' ;;
            sht3x) peripheral_names='sht3x(sample|centidegrees|hundredthsrh)' ;;
        esac
        set -- -DCRISP_I2C_EXTENDED_DEVICES_ONLY "$port/i2c-device-circuit.c" "$core/i2c_gpio.c" "$core/i2c_peripherals.c" "$core/i2c_sensors.c"
        ;;
    tcs34725)
        example_define=-DCRISP_TCS34725_EXAMPLE
        set -- "$port/i2c-snapshot-circuit.c" "$core/i2c_gpio.c" "$core/i2c_sensors.c"
        ;;
    sensor-snapshots|ina219|mpu6050|veml7700|sgp30)
        example_define=-DCRISP_SENSOR_SNAPSHOTS_EXAMPLE
        case "$scenario" in
            ina219) peripheral_names='ina219(begin|sample|shuntbyte|busbyte|busmillivolts|shunttenthsmv|currentmilliamps|powermilliwatts)' ;;
            mpu6050) peripheral_names='mpu6050(begin|sample|accelxbyte|accelybyte|gyroybyte|accelerationmg|gyrotenthsdps|temperaturetenthsc)' ;;
            veml7700) peripheral_names='veml7700(begin|sample|ambientbyte|whitebyte|lux)' ;;
            sgp30) peripheral_names='sgp30(sample|hydrogenbyte|ethanolbyte)' ;;
        esac
        set -- "$port/i2c-snapshot-circuit.c" "$core/i2c_gpio.c" "$core/i2c_sensors.c"
        ;;
    lcd20|i2c-peripherals|pcf8574|hd44780|ds3231|ds3231-calendar|mcp4725|at24c02|at24c02-block)
        example_define=-DCRISP_I2C_PERIPHERALS_EXAMPLE
        case "$scenario" in
            lcd20) example_define=-DCRISP_LCD20_EXAMPLE ;;
            hd44780)
                example_define=-DCRISP_LCD16_EXAMPLE
                peripheral_names='lcd16(begin|clear|cursor)|lcdbacklight'
                ;;
            pcf8574) peripheral_names='pcf8574(read|write|pin|setlatchpin|updatelatch)' ;;
            ds3231) peripheral_names='rtc(setsecond|readclock|second)' ;;
            ds3231-calendar)
                example_define=-DCRISP_CIRCUIT_CALENDAR
                peripheral_names='rtc(select|setdatetime|readclock|second|minute|hour|day|month|year|weekday)'
                ;;
            mcp4725) peripheral_names='dac(read|write|writemillivolts)' ;;
            at24c02) peripheral_names='eeprom(readbyte|writebyte)' ;;
            at24c02-block)
                example_define=-DCRISP_CIRCUIT_EEPROM_BLOCK
                peripheral_names='eeprom(select|put|get|save|load|bytescompleted)'
                ;;
        esac
        set -- "$port/i2c-peripheral-circuit.c" "$core/i2c_gpio.c" "$core/hd44780.c" "$core/pcf8574.c" \
            "$core/i2c_peripherals.c"
        ;;
    gpio-peripherals|shift-registers|74hc595|74hc165|seven-segment|tmp36)
        example_define=-DCRISP_GPIO_PERIPHERALS
        peripheral_names='shift595(write|setoutput)|shift165(read|input)|segment595(digit|clear|show)|adc(select|readmillivolts)|tmp36(millivolts|temperature|frommillivolts)|delayms'
        set -- "$port/gpio-circuit.c" "$core/spi_peripherals.c"
        ;;
    keypad)
        example_define=-DCRISP_KEYPAD_EXAMPLE
        peripheral_names='keypad4(scan|debounce|stablekey|pressedkey|releasedkey|keyascii)|delayms'
        set -- "$port/gpio-circuit.c"
        ;;
    spi-sensors|bh1750|max7219|max7219-chain|mcp3008|as5600|ssd1306)
        example_define=-DCRISP_I2C_DISPLAY_SENSORS_ONLY
        case "$scenario" in
            bh1750) peripheral_names='light(begin|sample|lowbyte|highbyte|kilolux|luxremainder)' ;;
            max7219) peripheral_names='matrix(select|begin|row|fill|clear|rowwithpixel)' ;;
            max7219-chain)
                matrix_pair=-DCRISP_MAX7219_PAIR
                peripheral_names='matrix(select|pairbegin|pairrow)'
                ;;
            mcp3008) peripheral_names='adc(select|readsingle|readdifferential|readmillivolts)' ;;
            as5600) peripheral_names='angle(raw|filtered|magnitude|degreestenths|magnetpresent)' ;;
            ssd1306) peripheral_names='oledpage(begin|write)' ;;
        esac
        set -- "$port/spi-sensor-circuit.c" "$core/i2c_gpio.c" "$core/spi_peripherals.c" "$core/circuit_devices.c" $matrix_pair
        ;;
    l293d)
        example_define=-DCRISP_L293D_EXAMPLE
        set -- "$port/gpio-circuit.c" "$core/gpio.c" "$core/circuit_devices.c" "$core/l293d_circuit.c"
        ;;
    servo)
        example_define=-DCRISP_SERVO_EXAMPLE
        peripheral_names='servopulse'
        set -- "$port/gpio-circuit.c" "$core/gpio.c" "$core/circuit_devices.c"
        ;;
    gpio-input|gpio-output|gpio|pwm|pwm-stop|button-led)
        example_define=-DCRISP_GPIO_MOTOR_EXAMPLE
        peripheral_names='gpio(inputpullup|read|output|write)|button(debounce|poll|ispressed|event)|ledpulse|delayms'
        set -- "$port/gpio-circuit.c" "$core/gpio.c" "$core/circuit_devices.c"
        ;;
    gpio-motor)
        example_define=-DCRISP_GPIO_MOTOR_EXAMPLE
        set -- "$port/gpio-circuit.c" "$core/gpio.c" "$core/circuit_devices.c"
        ;;
    *)
        echo "Unknown STM32F030 Circuit example: $scenario" >&2
        exit 2
        ;;
esac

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
        --allow-crisplib-circuit --crisplib-circuit-api "$lib/bindings/circuit/basic-native.json" --emit-c -o crispbasic.c
fi
if [ "$mode" = all ] || [ "$mode" = logo ]; then
    logo_source=$scenario.lgo
    if [ -n "$peripheral_names" ]; then
        # Keep checks for operands that the Logo wrapper transforms before
        # the provider sees them, such as a row number turned into a register.
        awk -v names="$peripheral_names" '
            $0 ~ ("^to cl(" names ")( |$)") {
                keep=1
                check = ($2 ~ /^cl(matrix(row|pairrow)|oledpagewrite)$/)
            }
            keep && ($1 != "if" || $2 == ":digit" || check) { print }
            /^end$/ { keep=0 }
        ' "$lib/bindings/circuit/peripherals.lgo" > logo.lgo
        cat "$lesson_source/$scenario.lgo" >> logo.lgo
        logo_source=logo.lgo
    else
        cp "$lesson_source/$scenario.lgo" "$logo_source"
    fi
    "$LOGOC" --target c89 "$logo_source" -o logo.c
fi
if [ "$mode" = all ] || [ "$mode" = cowgol ]; then
    python3 "$COWGOL_SOURCE/scripts/compile.py" "$lesson_source/$scenario.cow" \
        --bootstrap-cc "$host_cc" --cc "$host_cc" --profile embedded-console \
        --ram-size 1024 --emit c -I "$lib/bindings/cowgol/cgen" -I "$lib/bindings/circuit" -o cowgol.c
fi

for language in $languages; do
    extra=
    if [ "$language" = logo ]; then extra=-fno-inline; fi
    "$cc" $extra -mcpu="$cpu" -mthumb -Os -ffunction-sections -fdata-sections -flto \
        --specs=nano.specs -I"$lib" -I"$lib/include" -Dmain=crisp_stm32_program \
        -c "$language.c" -o "$language.o"
    if [ "$scenario" = lcd20 ] && [ "$language" = cowgol ]; then
        device_api=$core/lcd_circuit.c
    elif [ "$language" = cowgol ] && [ "$example_define" = -DCRISP_SSD1306_CANVAS_EXAMPLE ]; then
        device_api=$core/ssd1306_circuit.c
    else
        device_api=
    fi
    "$cc" -mcpu="$cpu" -mthumb -Os -ffunction-sections -fdata-sections -flto \
        -nostartfiles --specs=nano.specs --specs=nosys.specs -Wl,--gc-sections \
        -Wl,--defsym="$flash_symbol"=1 -T "$examples/flash.ld" -I"$lib/include" -I"$port" \
        "$device_define" "$example_define" \
        "$language.o" "$examples/main.c" "$core/circuit_api.c" "$core/circuit_text.c" ${device_api:+"$device_api"} "$@" -o "$out/$language.elf"
    "$objcopy" -O binary "$out/$language.elf" "$out/$language.bin"
done

[ "$mode" = all ] || [ "$mode" = ack ] || exit 0

# Use the installed ACK Thumb toolchain. The STM32 boots at its vector
# table, with a small console runtime and no RP2040 boot block.
ack=$(command -v "${ACK:-ack}")
ack_bin=$(dirname "$ack")
ack_descr=${ACK_THUMB_DESCR:-"$ack_bin/../share/ack/descr/rp2040"}
sed -e '/^#/d' -e '/^name cv/,$d' \
    -e 's/0x10000100/0x08000000/g' \
    -e 's|{PLATFORMDIR}/boot.o|ack-boot.o|' \
    -e '/(\.bas:{TAIL}=/d' -e '/(\.p:{TAIL}=/d' \
    "$ack_descr" > stm32.descr
if ! grep -q 'HEAD}=ack-boot.o' stm32.descr; then
    echo "ACK Thumb descriptor has no compatible startup hook" >&2
    exit 1
fi

"$cc" -mcpu="$cpu" -mthumb -Os -ffreestanding -ffunction-sections -fdata-sections \
    -nostdlib -Wl,--gc-sections $service_flags -T "$examples/service.ld" -I"$lib/include" \
    "$device_define" "$example_define" "$examples/service-entry.S" "$examples/service.c" \
    "$@" -lgcc -o service.elf
"$objcopy" -O binary service.elf service.bin

sed "s/^\.data4 0x20001000$/.data4 $stack_top/" "$examples/ack-boot.s" > ack-boot.s
"$ack" -m./stm32.descr -c -o ack-boot.o ack-boot.s
"$ack" -m./stm32.descr -c -o ack-service.o "$examples/ack-service.s"
"$ack" -m./stm32.descr -c -I"$port" -I"$lib/include" "$device_define" "$example_define" -DCRISP_ACK_BASIC_RUNTIME -o ack-basic-runtime.o "$examples/ack-runtime.c"
"$ack" -m./stm32.descr -c -I"$port" -I"$lib/include" "$device_define" "$example_define" -o pascal-runtime.o "$examples/ack-runtime.c"
ack_device=
case "$scenario" in
    tcs34725) device_api=$core/tcs34725_circuit.c ;;
    lcd20|hd44780) device_api=$core/lcd_circuit.c ;;
    l293d) device_api=$core/l293d_circuit.c ;;
    oled-text|sh1106-text) device_api=$core/ssd1306_circuit.c ;;
    *) device_api= ;;
esac
if [ -n "$device_api" ]; then
    ack_device=device-api.o
    "$ack" -m./stm32.descr -c -I"$lib/include" -o "$ack_device" "$device_api"
fi
ack_lcd=
if [ "$scenario" = lcd20 ] || [ "$scenario" = hd44780 ]; then
    ack_lcd=lcd-ack.o
    "$ack" -m./stm32.descr -c -I"$lib/include" -o "$ack_lcd" "$lib/bindings/ack/lcd.c"
fi
ack_named=
ack_basic_named=
if [ -n "$peripheral_names" ]; then
    # ACK links each object in full. Compile only the named wrappers used
    # by the fixture so they fit in the 8 KiB application window.
    for surface in "$core/circuit_api.c" "$lib/bindings/ack/circuit_basic.c"; do
        awk -v names="$peripheral_names" '
            /^#include/ { print }
            $0 ~ ("^(int|void) clb?(" names ")\\(") { keep=1 }
            keep { print }
            /^}/ { keep=0 }
        ' "$surface" > "${surface##*/}"
        "$ack" -m./stm32.descr -c -I"$lib/include" -o "${surface##*/}.o" "${surface##*/}"
    done
    ack_named=circuit_api.c.o
    ack_basic_named=circuit_basic.c.o
fi
"$ack" -m./stm32.descr -c.out -o ack-basic.out "$lesson_source/$scenario-ack.bas" ack-basic-runtime.o ack-service.o ${ack_device:+"$ack_device"} ${ack_lcd:+"$ack_lcd"} ${ack_basic_named:+"$ack_basic_named"} ${ack_named:+"$ack_named"}
# ACK records the Pascal source name for diagnostics.
cp "$lesson_source/$scenario.p" "$scenario.p"
"$ack" -m./stm32.descr -c.out -o pascal.out "$scenario.p" pascal-runtime.o ack-service.o ${ack_device:+"$ack_device"} ${ack_named:+"$ack_named"}
for language in ack-basic pascal; do
    if ! "$ack_bin/asize" "$language.out" | awk -v limit="$ack_ram" -F '[+ ]' 'NR == 1 {ok = NF >= 5 && $3 + $4 <= limit} END {exit !ok}'; then
        echo "$language exceeds the ACK application RAM window" >&2
        exit 1
    fi
    "$ack_bin/aout2bin" -b 0x08000000 -r "$language.out" "$language.bin"
    python3 - "$language.bin" service.bin "$out/$language.bin" <<'PY'
from pathlib import Path
import sys

app, service, output = map(Path, sys.argv[1:])
application = app.read_bytes()
driver = service.read_bytes()
if not (0 < len(application) <= 8192 and 0 < len(driver) <= 8192):
    sys.exit("STM32 application and peripheral driver each need to fit in 8 KiB")
output.write_bytes(application.ljust(8192, b"\xff") + driver)
PY
done
