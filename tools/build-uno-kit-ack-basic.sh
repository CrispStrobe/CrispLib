#!/bin/sh
# SPDX-License-Identifier: MIT
set -eu

if [ "$#" -ne 3 ]; then
    echo "Usage: $0 PROGRAM.bas OUTPUT_DIRECTORY lcd|keypad|encoder|max7219" >&2
    exit 2
fi
: "${ACK_AVR_OBJ:?Set ACK_AVR_OBJ to the built ACK EM22 and AVR tools}"
: "${ACK_AVR_SOURCE:?Set ACK_AVR_SOURCE to the matching ACK checkout}"

root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
program=$(CDPATH= cd -- "$(dirname -- "$1")" && pwd)/$(basename -- "$1")
case "$program" in
    *.bas) name=$(basename -- "$program" .bas) ;;
    *) echo "Expected an ACK EM BASIC (.bas) program" >&2; exit 2 ;;
esac
out_arg=$2
profile=$3
obj=$(CDPATH= cd -- "$ACK_AVR_OBJ" && pwd)
source_tree=$(CDPATH= cd -- "$ACK_AVR_SOURCE" && pwd)
export ACKDIR="$obj/staging"
ack="$ACKDIR/bin/ack"
mcg="$obj/mach/avr/+mcg/mcg"
assembler="$obj/mach/avr/+as/as"
platform="$source_tree/plat/atmega328p"
examples="$root/examples/circuit/atmega328p"
port="$root/c/ports/atmega328p"
core="$root/c/core"

capture_define=
case "$profile" in
    lcd|keypad|encoder)
        case "$profile" in
            lcd) facade=-DCRISP_UNO_ACK_LCD ;;
            keypad) facade=-DCRISP_UNO_ACK_KEYPAD ;;
            encoder)
                facade=-DCRISP_UNO_ACK_ENCODER
                capture_define=-DCRISP_UNO_ENCODER_CAPTURE
                ;;
        esac
        set -- "$port/uno-kit-controls.c" "$core/hd44780_gpio.c" "$core/uno_kit.c"
        ;;
    max7219)
        facade=-DCRISP_UNO_ACK_MAX7219
        set -- "$port/uno-kit-max7219.c" "$core/spi_peripherals.c"
        ;;
    *) echo "Unknown ACK BASIC Uno kit profile: $profile" >&2; exit 2 ;;
esac

mkdir -p "$out_arg"
out=$(CDPATH= cd -- "$out_arg" && pwd)
work=$(mktemp -d "$out/ack-uno-kit-basic.XXXXXXXX")
trap 'find "$work" -type f -delete; rmdir "$work"' EXIT
cd "$work"

compile() {
    unit=$1
    stem=$(basename -- "$unit")
    shift
    "$ack" -mem22 -O "$@" -c "$unit" -o "$stem.em"
    "$mcg" "$stem.em" > "$stem.s"
    "$assembler" -u -o "$stem.o" "$stem.s"
}

for unit in "$port/uno-kit-circuit.c" "$core/i2c_gpio.c" "$@" "$root/bindings/ack/uno_kit_basic.c"; do
    compile "$unit" -ansi -DCRISP_UNO_KIT_CONSOLE_ONLY "$facade" ${capture_define:+"$capture_define"} \
        -DCRISP_I2C_GPIO_CPU_PACES_PINS -DF_CPU=16000000UL -DPC4=4 -DPC5=5 \
        -I"$root/include" -I"$platform/probe-include"
done
compile "$program"

for unit in boot probe-begin probe-end console-probe-runtime; do
    "$assembler" -u -o "$unit.o" "$platform/$unit.s"
done
"$assembler" -u -o kit-basic-runtime.o "$examples/ack-uno-kit-basic-runtime.s"
"$assembler" -u -o libem.o "$source_tree/mach/avr/libem/libem.s"
vectors=
if [ "$profile" = encoder ]; then
    vectors=encoder-irq.o
    "$assembler" -u -o "$vectors" "$examples/ack-uno-kit-encoder-irq.s"
fi

"$ACKDIR/lib/ack/em_led" -a0:2 -a1:2 -a2:2 -a3:8 -b0:0 -b2:0x100 -o "$name.out" \
    ${vectors:+"$vectors"} boot.o probe-begin.o "$name.bas.o" kit-basic-runtime.o \
    console-probe-runtime.o ./*.c.o libem.o probe-end.o

"$ACKDIR/bin/anm" -n "$name.out" > symbols
end_rom=$(awk '$NF == "endrom" { print $1 }' symbols)
begin_data=$(awk '$NF == "begdata" { print $1 }' symbols)
end_data=$(awk '$NF == "enddata" { print $1 }' symbols)
end_bss=$(awk '$NF == "endbss" { print $1 }' symbols)
flash_bytes=$((0x$end_rom + 0x$end_data - 0x$begin_data))
if [ "$flash_bytes" -gt 32256 ]; then
    echo "Firmware exceeds the Arduino Uno R3 application flash (32256 bytes)" >&2
    exit 1
fi
"$ACKDIR/bin/aout2hex" -b 0 -r "$name.out" "$out/$name.hex"
printf '%s: %d bytes static SRAM including alignment\n' "$name" "$((0x$end_bss - 0x$begin_data))"
