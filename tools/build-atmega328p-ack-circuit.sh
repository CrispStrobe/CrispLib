#!/bin/sh
# SPDX-License-Identifier: MIT
set -eu

if [ "$#" -ne 2 ]; then
    echo "Usage: $0 spi-sensors|i2c-peripherals|sensor-snapshots|gpio-peripherals OUTPUT_DIRECTORY" >&2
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
out_dir=$2
core=$lib/c/core
port=$lib/c/ports/atmega328p
case "$scenario" in
    gpio-peripherals)
        names='shift595write|shift165read|segment595(digit|clear)|keypad4scan|adcselect|tmp36millivolts|delayms'
        count=8
        define=-DCRISP_AVR_GPIO_PERIPHERALS
        set -- "$port/gpio-circuit.c" "$core/gpio.c" "$core/l293d_circuit.c" "$core/spi_peripherals.c"
        ;;
    spi-sensors)
        names='matrix(select|begin|test|row)|adc(select|readsingle|readdifferential)|light(begin|sample|lowbyte|highbyte)|angle(raw|filtered|magnetstatus|gain|magnitude)|oledpage(begin|write)'
        count=18
        define=-DCRISP_I2C_DISPLAY_SENSORS_ONLY
        set -- "$port/spi-sensor-circuit.c" "$core/i2c_gpio.c" "$core/spi_peripherals.c" "$core/circuit_devices.c"
        ;;
    i2c-peripherals)
        names='pcf8574(read|write)|delayms|lcd16(begin|clear|cursor|put)|lcd(capture|restore)|rtc(setsecond|readclock|second|temperaturecode)|dac(write|read)|eeprom(writebyte|readbyte)'
        count=17
        define=-DCRISP_LCD20_EXAMPLE
        set -- "$port/i2c-peripheral-circuit.c" "$core/i2c_gpio.c" "$core/hd44780.c" "$core/pcf8574.c" "$core/i2c_peripherals.c"
        ;;
    sensor-snapshots)
        names='tcs34725(begin|sample|clearbyte|bluebyte)|ina219(begin|sample|shuntbyte|busbyte)|mpu6050(begin|sample|accelybyte|gyroxbyte)|veml7700(begin|sample|ambientbyte|whitebyte)|sgp30(sample|hydrogenbyte|ethanolbyte)'
        count=19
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

for unit do
    compile "$unit" -ansi "$define" -DF_CPU=16000000UL \
        -DPB1=1 -DPB2=2 -DPB3=3 -DPB4=4 -DPB5=5 -DPC4=4 -DPC5=5 \
        -I"$lib/include" -I"$platform/probe-include"
done
if [ "$scenario" = i2c-peripherals ]; then
    # ACK links a whole object, so only retain the LCD text helpers.
    sed '/^int cloledtext(/,$d' "$core/circuit_text.c" > circuit_text.c
    compile circuit_text.c -ansi -I"$lib/include"

    compile "$examples/ack-pascal-array.c" -ansi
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
case "$scenario" in
    spi-sensors|gpio-peripherals)
        cp "$platform/boot.s" boot.s
        # Keep the ACK pilot's startup and UART receipt for SPI.
        sed -e 's/motorok/busok/g' -e 's/motorerror/buserror/g' -e 's/MOTOR/BUS/g' \
            "$platform/l293d-probe-runtime.s" > fixture-runtime.s
        if [ "$scenario" = gpio-peripherals ]; then
            cat >> fixture-runtime.s <<'ASM'
.define liveok
.sect .text
liveok:
    ldi r30, lo8(live_text)
    ldi r31, hi8(live_text)
    jmp report
.sect .rom
live_text:
    .asciz "LIVE OK\n"
ASM
            set -- gpio-circuit.c.o gpio.c.o l293d_circuit.c.o spi_peripherals.c.o
        else
            set -- spi-sensor-circuit.c.o i2c_gpio.c.o spi_peripherals.c.o circuit_devices.c.o
        fi
        ;;
    i2c-peripherals)
        # Interpose on console output so Logo and ACK BASIC share LCD capture.
        sed 's/_avr_putc/_avr_uart_putc/g' "$platform/boot.s" > boot.s
        cat >> boot.s <<'ASM'
.define crisp_avr_rom_start
.sect .rom
crisp_avr_rom_start:
ASM
        cp "$examples/ack-i2c-runtime.s" fixture-runtime.s
        set -- i2c-peripheral-circuit.c.o i2c_gpio.c.o hd44780.c.o pcf8574.c.o \
            i2c_peripherals.c.o circuit_text.c.o ack-pascal-array.c.o
        ;;
    sensor-snapshots)
        cp "$platform/boot.s" boot.s
        cp "$examples/ack-snapshot-runtime.s" fixture-runtime.s
        set -- i2c-snapshot-circuit.c.o i2c_gpio.c.o i2c_sensors.c.o
        ;;
esac
"$assembler" -u -o boot.o boot.s
"$assembler" -u -o fixture-runtime.o fixture-runtime.s
"$assembler" -u -o libem.o "$source_tree/mach/avr/libem/libem.s"

compile "$examples/$scenario-ack.bas"
compile "$examples/$scenario.p" -Rpc-B1

link() {
    image=$1
    shift
    "$ACKDIR/lib/ack/em_led" -a0:2 -a1:2 -a2:2 -a3:8 -b0:0 -b2:0x100 -o "$image.out" \
        boot.o probe-begin.o "$@" fixture-runtime.o console-probe-runtime.o \
        circuit_api.c.o libem.o probe-end.o
    "$ACKDIR/bin/anm" -n "$image.out" > "$image.symbols"
    if [ "$scenario" = i2c-peripherals ]; then
        # The Pascal literal reader distinguishes flash from SRAM by address.
        rom_start=$(awk '$NF == "crisp_avr_rom_start" { print $1 }' "$image.symbols")
        if [ -z "$rom_start" ] || [ "$((0x$rom_start))" -lt "$((0x900))" ]; then
            echo "ACK AVR fixture ROM overlaps the Pascal reader's SRAM address range" >&2
            exit 1
        fi
    fi
    "$ACKDIR/bin/aout2hex" -b 0 -r "$image.out" "$out/$image.hex"
    end_bss=$(awk '$NF == "endbss" { print $1 }' "$image.symbols")
    printf '%s: %d bytes static SRAM including alignment\n' "$image" "$((0x$end_bss - 0x100))"
}
link ack-basic "$scenario-ack.bas.o" circuit_basic.c.o "$@"
link ack-pascal probe-pascal-entry.o "$scenario.p.o" "$@"
