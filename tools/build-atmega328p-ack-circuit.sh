#!/bin/sh
# SPDX-License-Identifier: MIT
set -eu

if [ "$#" -ne 2 ]; then
    echo "Usage: $0 spi-sensors|i2c-peripherals|sensor-snapshots|gpio-motor|gpio-input|gpio-output|gpio|pwm|pwm-stop|button-led|gpio-peripherals|shift-registers|bmp280|servo|lcd20|oled-text|sh1106-text|pcf8574|hd44780|ds3231|mcp4725|at24c02|tcs34725|ina219|mpu6050|veml7700|sgp30|ds1307|mcp23017|ds1621|adxl345|sht3x|max7219|max7219-chain|mcp3008|bh1750|as5600|ssd1306|74hc595|74hc165|seven-segment|tmp36|keypad OUTPUT_DIRECTORY" >&2
    echo 'Add -stop to pcf8574, ds3231, mcp3008, bh1750, as5600, ssd1306, bmp280 or servo for a continuous lesson.' >&2
    exit 2
fi
: "${ACK_AVR_OBJ:?Set ACK_AVR_OBJ to the built ACK EM22 and AVR tools}"
: "${ACK_AVR_SOURCE:?Set ACK_AVR_SOURCE to the ACK startup pilot checkout}"

lib=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
examples=$lib/examples/circuit/atmega328p
obj=$(CDPATH= cd -- "$ACK_AVR_OBJ" && pwd)
source_tree=$(CDPATH= cd -- "$ACK_AVR_SOURCE" && pwd)
platform=$source_tree/plat/atmega328p
export ACKDIR="$obj/staging"
ack=$ACKDIR/bin/ack
mcg=$obj/mach/avr/+mcg/mcg
assembler=$obj/mach/avr/+as/as

scenario=$1
runtime=$scenario
out_dir=$2
core=$lib/c/core
port=$lib/c/ports/atmega328p
lesson=
api=
# Use the same board provider and bindings for the continuous variant.
continuous=
case "$scenario" in
    pcf8574-stop|ds3231-stop|mcp3008-stop|bh1750-stop|as5600-stop|ssd1306-stop|bmp280-stop|servo-stop)
        continuous=1
        scenario=${scenario%-stop}
        runtime=$scenario
        ;;
esac
case "$scenario" in
    bmp280)
        names='bmp280(begin|sample|temperaturecode|pressure|temperaturetenthsc|pressuretenthshpa)'
        count=6
        define=-DCRISP_BMP280_EXTERNAL_COMPENSATION
        lesson=bmp280
        set -- "$port/bmp280-circuit.c" "$core/i2c_gpio.c" "$core/circuit_devices.c"
        ;;
    servo)
        names='servopulse'
        count=1
        define=-DCRISP_AVR_SERVO
        lesson=servo
        set -- "$port/gpio-circuit.c" "$core/gpio.c" "$core/l293d_circuit.c"
        ;;
    lcd20)
        names='lcd20(begin|clear|cursor)|lcd(capture|restore)'
        count=5
        define=-DCRISP_LCD20_EXAMPLE
        lesson=lcd20
        set -- "$port/i2c-peripheral-circuit.c" "$core/i2c_gpio.c" "$core/hd44780.c" \
            "$core/pcf8574.c" "$core/i2c_peripherals.c" "$core/lcd_circuit.c"
        ;;
    oled-text|sh1106-text)
        names='oledpagebegin'
        count=1
        define=-DCRISP_I2C_DISPLAY_SENSORS_ONLY
        lesson=oled
        set -- "$port/oled-circuit.c" "$core/i2c_gpio.c" "$core/circuit_devices.c" \
            "$core/ssd1306_canvas.c" "$core/ssd1306_circuit.c"
        ;;
    gpio-motor)
        runtime=basic-gpio
        names='gpio(input|output|read|write)|buttondebounce|ledpulse|delayms|motor(begin|forward|reverse|brake|coast)'
        count=12
        define=
        set -- "$port/gpio-circuit.c" "$core/gpio.c" "$core/l293d_circuit.c"
        ;;
    gpio-input|gpio-output|gpio|pwm|pwm-stop|button-led)
        runtime=basic-gpio
        names='gpio(inputpullup|output|read|write)|buttondebounce|ledpulse|delayms'
        count=7
        case "$scenario" in
            gpio-input|gpio|button-led) names="$names|button(poll|ispressed|event)"; count=10 ;;
        esac
        define=
        set -- "$port/gpio-circuit.c" "$core/gpio.c" "$core/l293d_circuit.c"
        ;;
    gpio-peripherals|shift-registers|74hc595|74hc165|seven-segment|tmp36|keypad)
        runtime=gpio-peripherals
        names='shift595write|shift165read|segment595(digit|clear)|keypad4scan|adc(select|readmillivolts)|tmp36(millivolts|temperature|frommillivolts)|delayms'
        count=11
        case "$scenario" in
            74hc595) names="$names|shift595setoutput"; count=12 ;;
            seven-segment) names="$names|segment595show"; count=12 ;;
            74hc165) names="$names|shift165input"; count=12 ;;
            keypad) names="$names|keypad4(debounce|stablekey|pressedkey|releasedkey|keyascii)"; count=16 ;;
        esac
        define=-DCRISP_AVR_GPIO_PERIPHERALS
        set -- "$port/gpio-circuit.c" "$core/gpio.c" "$core/l293d_circuit.c" "$core/spi_peripherals.c"
        ;;
    spi-sensors|max7219|max7219-chain|mcp3008|bh1750|as5600|ssd1306)
        runtime=spi-sensors
        names='matrix(select|begin|test|row)|adc(select|readsingle|readdifferential)|light(begin|sample|lowbyte|highbyte)|angle(raw|filtered|magnetstatus|gain|magnitude)|oledpage(begin|write)'
        count=18
        if [ "$scenario" = max7219 ]; then names="$names|matrix(fill|clear|rowwithpixel)"; count=21; fi
        define=-DCRISP_I2C_DISPLAY_SENSORS_ONLY
        if [ "$scenario" = max7219-chain ]; then
            define="$define -DCRISP_MAX7219_PAIR"
            names='matrix(select|pairbegin|pairrow)'
            count=3
        fi
        set -- "$port/spi-sensor-circuit.c" "$core/i2c_gpio.c" "$core/spi_peripherals.c" "$core/circuit_devices.c"
        ;;
    i2c-peripherals|pcf8574|hd44780|ds3231|mcp4725|at24c02)
        runtime=i2c-peripherals
        names='pcf8574(read|write)|delayms|lcd16(begin|clear|cursor|put)|lcd(capture|restore)|rtc(setsecond|readclock|second|temperaturecode)|dac(write|read|writemillivolts)|eeprom(writebyte|readbyte)'
        count=18
        if [ "$scenario" = hd44780 ]; then names="$names|lcdbacklight"; count=19; fi
        if [ "$scenario" = pcf8574 ]; then
            names="$names|pcf8574(pin|setlatchpin|updatelatch)"
            count=21
        fi
        define=-DCRISP_LCD20_EXAMPLE
        set -- "$port/i2c-peripheral-circuit.c" "$core/i2c_gpio.c" "$core/hd44780.c" "$core/pcf8574.c" "$core/i2c_peripherals.c"
        ;;
    ds1307|mcp23017|ds1621|adxl345|sht3x)
        runtime=sensor-snapshots
        case "$scenario" in
            ds1307) names='ds1307(select|setdatetime|sample|field|halted)|delayms'; count=6 ;;
            mcp23017) names='mcp23017(configureport|writeport|readport)|delayms'; count=4 ;;
            ds1621) names='ds1621(start|stop|sample|halfdegrees)|delayms'; count=5 ;;
            adxl345) names='adxl345(begin|sample|axis)|delayms'; count=4 ;;
            sht3x) names='sht3x(sample|centidegrees|hundredthsrh)'; count=3 ;;
        esac
        define="-DCRISP_I2C_GPIO_CPU_PACES_PINS -DCRISP_I2C_EXTENDED_DEVICES_ONLY"
        set -- "$port/i2c-device-circuit.c" "$core/i2c_gpio.c" "$core/i2c_peripherals.c" "$core/i2c_sensors.c"
        ;;
    sensor-snapshots|tcs34725|ina219|mpu6050|veml7700|sgp30)
        runtime=sensor-snapshots
        names='tcs34725(begin|sample|clearbyte|bluebyte)|ina219(begin|sample|shuntbyte|busbyte)|mpu6050(begin|sample|accelybyte|gyroxbyte)|veml7700(begin|sample|ambientbyte|whitebyte)|sgp30(sample|hydrogenbyte|ethanolbyte)'
        count=19
        if [ "$scenario" = mpu6050 ]; then
            names='mpu6050(begin|sample|accelxbyte|accelybyte|gyroybyte)'
            count=5
        fi
        # The ACK-generated register callbacks supply the standard-mode spacing.
        define=-DCRISP_I2C_GPIO_CPU_PACES_PINS
        set -- "$port/i2c-snapshot-circuit.c" "$core/i2c_gpio.c" "$core/i2c_sensors.c"
        ;;
    *)
        echo "Unknown ACK AVR example: $scenario" >&2
        exit 2
        ;;
esac
mkdir -p "$out_dir"
out=$(CDPATH= cd -- "$out_dir" && pwd)

work=$(mktemp -d "$out/atmega328p-ack.XXXXXXXX")
trap 'rm -rf "$work"' EXIT
cd "$work"

compile() {
    input=$1
    name=${input##*/}
    shift
    "$ack" -mem22 -O "$@" -c "$input" -o "$name.em"
    "$mcg" "$name.em" > "$name.s"
    "$assembler" -u -o "$name.o" "$name.s"
}

objects=
for unit do
    compile "$unit" -ansi $define -DF_CPU=16000000UL -DCRISP_AVR_ACK_FONT \
        -DPB1=1 -DPB2=2 -DPB3=3 -DPB4=4 -DPB5=5 -DPC4=4 -DPC5=5 \
        -I"$lib/include" -I"$platform/probe-include"
    objects="$objects ${unit##*/}.o"
done
if [ "$runtime" = i2c-peripherals ]; then
    # ACK links a whole object, so only retain the LCD text helpers.
    sed '/^int cloledtext(/,$d' "$core/circuit_text.c" > circuit_text.c
    compile circuit_text.c -ansi -I"$lib/include"
    objects="$objects circuit_text.c.o"
fi
case "$runtime" in
    i2c-peripherals|lcd20|oled-text|sh1106-text)
        compile "$examples/ack-pascal-array.c" -ansi
        "$assembler" -u -o ack-read-char.o "$examples/ack-read-char.s"
        objects="$objects ack-pascal-array.c.o ack-read-char.o"
        ;;
esac
if [ "$scenario" = bmp280 ]; then
    # Keep the ACK AVR application's 16-bit calls and I²C. The shared
    # compensation needs libgcc's supported 32-bit arithmetic.
    "$assembler" -u -o bmp280-entry.o "$examples/ack-bmp280-entry.s"
    objects="$objects bmp280-entry.o"
    "${AVR_CC:-avr-gcc}" -mmcu=atmega328p -Os -ffunction-sections -fdata-sections -nostartfiles -nostdlib \
        -DCRISP_BMP280_FIXED32 -DCRISP_BMP280_COMPENSATION_EXPORT -I"$lib/include" \
        -Wl,--gc-sections,--section-start=.text=0x7000,-e,crisp_bmp280_service \
        "$examples/bmp280-service.S" "$core/circuit_devices.c" -lgcc -o compensation.elf
    "${AVR_OBJCOPY:-avr-objcopy}" -O ihex -j .text compensation.elf compensation.hex
fi
if [ -n "$lesson" ]; then
    if [ "$lesson" = oled ]; then
        compile "$lib/bindings/ack/oled.c" -ansi -I"$lib/include"
        objects="$objects oled.c.o"
        python3 "$lib/tools/emit-oled-font.py" "$core/ssd1306_font.h" > oled-font.s
        "$assembler" -u -o oled-font.o oled-font.s
        objects="$objects oled-font.o"
    fi
    compile "$examples/ack-lesson.c" -ansi -I"$lib/include"
    objects="$objects ack-lesson.c.o"
fi

# The compact ACK AVR link keeps only the named wrappers used by the fixture.
# These functions all delegate to the same board provider as the C builds.
for surface in "$lib/c/core/circuit_api.c" "$lib/bindings/ack/circuit_basic.c"; do
    awk -v names="$names" -v expected="$count" '
        /^#include/ { print }
        $0 ~ ("^(int|void) clb?(" names ")\\(") { keep=1; count++ }
        keep { print }
        /^}/ { keep=0 }
        END { if (count != expected || keep) exit 1 }
    ' "$surface" > "${surface##*/}"
    compile "${surface##*/}" -ansi -I"$lib/include"
done

for unit in console-probe-runtime probe-begin probe-end probe-pascal-entry; do
    "$assembler" -u -o "$unit.o" "$platform/$unit.s"
done
case "$runtime" in
    spi-sensors|gpio-peripherals)
        cp "$platform/boot.s" boot.s
        sed -e 's/motorok/busok/g' -e 's/motorerror/buserror/g' -e 's/MOTOR/BUS/g' \
            "$platform/l293d-probe-runtime.s" > fixture-runtime.s
        if [ "$scenario" = gpio-peripherals ]; then
            cat >> fixture-runtime.s <<'ASM'
.define _liveok
.sect .text
_liveok:
    ldi r30, lo8(live_text)
    ldi r31, hi8(live_text)
    jmp report
.sect .rom
live_text:
    .asciz "LIVE OK\n"
ASM
        fi
        ;;
    i2c-peripherals)
        cp "$platform/boot.s" boot.s
        cp "$examples/ack-i2c-runtime.s" fixture-runtime.s
        ;;
    basic-gpio)
        cp "$platform/boot.s" boot.s
        sed -e 's/sensorreport/clreport/g' -e 's/SENSOR/GPIO/g' \
            "$examples/ack-snapshot-runtime.s" > fixture-runtime.s
        cat "$examples/ack-gpio-phase.s" >> fixture-runtime.s
        compile "$examples/ack-gpio-phase.c" -ansi
        objects="$objects ack-gpio-phase.c.o"
        ;;
    sensor-snapshots)
        cp "$platform/boot.s" boot.s
        cp "$examples/ack-snapshot-runtime.s" fixture-runtime.s
        ;;
    *)
        cp "$platform/boot.s" boot.s
        sed -e 's/sensorreport/clreport/g' -e 's/SENSOR/BUS/g' \
            "$examples/ack-snapshot-runtime.s" > fixture-runtime.s
        ;;
esac
case "$runtime" in
    i2c-peripherals|lcd20|oled-text|sh1106-text)
        sed 's/[.]avr_putc/.avr_uart_putc/g' boot.s > capture-boot.s
        mv capture-boot.s boot.s
        # The receipt must bypass the capture hook even on the error path.
        sed 's/[.]avr_putc/.avr_uart_putc/g' fixture-runtime.s > capture-runtime.s
        mv capture-runtime.s fixture-runtime.s
        "$assembler" -u -o ack-console-capture.o "$examples/ack-console-capture.s"
        objects="$objects ack-console-capture.o"
        cat >> boot.s <<'ASM'
.define crisp_avr_rom_start
.sect .rom
crisp_avr_rom_start:
ASM
        ;;
esac
"$assembler" -u -o boot.o boot.s
"$assembler" -u -o fixture-runtime.o fixture-runtime.s
"$assembler" -u -o libem.o "$source_tree/mach/avr/libem/libem.s"

lesson_source=$examples
if [ "$scenario" = button-led ]; then
    lesson_source=$work/continuous
    python3 "$lib/tools/prepare-continuous-button.py" "$examples" "$lesson_source"
elif [ -n "$continuous" ]; then
    lesson_source=$work/continuous
    python3 "$lib/tools/prepare-peripheral-stop.py" "$examples" "$lesson_source" "$scenario"
fi
compile "$lesson_source/$scenario-ack.bas"
compile "$lesson_source/$scenario.p" -Rpc-B1

link() {
    image=$1
    shift
    "$ACKDIR/lib/ack/em_led" -a0:2 -a1:2 -a2:2 -a3:8 -b0:0 -b2:0x100 -o "$image.out" \
        boot.o probe-begin.o "$@" fixture-runtime.o console-probe-runtime.o \
        circuit_api.c.o libem.o probe-end.o
    "$ACKDIR/bin/anm" -n "$image.out" > "$image.symbols"
    case "$runtime" in
    i2c-peripherals|lcd20|oled-text|sh1106-text)
        # The Pascal literal reader distinguishes flash from SRAM by address.
        rom_start=$(awk '$NF == "crisp_avr_rom_start" { print $1 }' "$image.symbols")
        if [ -z "$rom_start" ] || [ "$((0x$rom_start))" -lt "$((0x900))" ]; then
            echo "ACK AVR fixture ROM overlaps the Pascal reader's SRAM address range" >&2
            exit 1
        fi
        ;;
    esac
    "$ACKDIR/bin/aout2hex" -b 0 -r "$image.out" "$out/$image.hex"
    if [ "$scenario" = bmp280 ]; then
        python3 "$lib/tools/join-avr-service.py" "$out/$image.hex" compensation.hex
    fi
    # 32 KB flash; the assembler tools do not know the device's size.
    python3 "$lib/tools/check-ihex-size.py" "$out/$image.hex" 32768
    end_bss=$(awk '$NF == "endbss" { print $1 }' "$image.symbols")
    printf '%s: %d bytes static SRAM including alignment\n' "$image" "$((0x$end_bss - 0x100))"
}
link ack-basic "$scenario-ack.bas.o" circuit_basic.c.o $objects
link ack-pascal probe-pascal-entry.o "$scenario.p.o" $objects
