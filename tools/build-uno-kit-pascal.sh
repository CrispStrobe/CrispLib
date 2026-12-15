#!/bin/sh
# SPDX-License-Identifier: MIT
set -eu
if [ "$#" -lt 2 ] || [ "$#" -gt 3 ]; then
    echo "Usage: $0 PROGRAM.p OUTPUT_DIRECTORY [core|infrared|rfid]" >&2
    exit 2
fi
: "${ACK_AVR_OBJ:?Set ACK_AVR_OBJ to the built ACK EM22 and AVR tools}"
: "${ACK_AVR_SOURCE:?Set ACK_AVR_SOURCE to the matching ACK checkout}"
root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
program=$(CDPATH= cd -- "$(dirname -- "$1")" && pwd)/$(basename -- "$1")
name=$(basename -- "$program" .p)
obj=$(CDPATH= cd -- "$ACK_AVR_OBJ" && pwd)
source_tree=$(CDPATH= cd -- "$ACK_AVR_SOURCE" && pwd)
export ACKDIR="$obj/staging"
ack="$ACKDIR/bin/ack"
mcg="$obj/mach/avr/+mcg/mcg"
assembler="$obj/mach/avr/+as/as"
platform="$source_tree/plat/atmega328p"
mkdir -p "$2"
out=$(CDPATH= cd -- "$2" && pwd)
work=$(mktemp -d "$out/ack-uno-kit.XXXXXXXX")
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

set -- "${3:-core}"
case "$1" in
    core)
        define=-DCRISP_QMI8658C_RAW_ONLY
        set -- "$root/c/core/ds1307.c" "$root/c/core/qmi8658c.c" "$root/c/core/seven_segment.c"
        ;;
    infrared)
        define=-DCRISP_UNO_KIT_CONSOLE_ONLY
        set -- "$root/c/ports/atmega328p/uno-kit-infrared.c" "$root/c/core/ir_nec.c"
        ;;
    rfid)
        define=-DCRISP_UNO_KIT_CONSOLE_ONLY
        set -- "$root/c/ports/atmega328p/uno-kit-rfid.c" "$root/c/core/mfrc522.c"
        ;;
    *) echo "Unknown Uno kit provider: $1" >&2; exit 2 ;;
esac
for unit in "$root/c/ports/atmega328p/uno-kit-circuit.c" "$root/c/core/i2c_gpio.c" "$@"; do
    compile "$unit" -ansi "$define" -DCRISP_I2C_GPIO_CPU_PACES_PINS \
        -DF_CPU=16000000UL -DPC4=4 -DPC5=5 -I"$root/include" -I"$platform/probe-include"
done
compile "$program" -Rpc-B1
"$assembler" -u -o boot.o "$platform/boot.s"
"$assembler" -u -o probe-begin.o "$platform/probe-begin.s"
"$assembler" -u -o probe-end.o "$platform/probe-end.s"
"$assembler" -u -o console.o "$platform/console-probe-runtime.s"
"$assembler" -u -o kit-runtime.o "$root/examples/circuit/atmega328p/ack-uno-kit-runtime.s"
"$assembler" -u -o libem.o "$source_tree/mach/avr/libem/libem.s"
"$ACKDIR/lib/ack/em_led" -a0:2 -a1:2 -a2:2 -a3:8 -b0:0 -b2:0x100 -o "$name.out" \
    boot.o probe-begin.o "$name.p.o" kit-runtime.o console.o \
    ./*.c.o libem.o probe-end.o
"$ACKDIR/bin/aout2hex" -b 0 -r "$name.out" "$out/$name.hex"
