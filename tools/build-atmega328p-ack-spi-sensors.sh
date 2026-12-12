#!/bin/sh
# SPDX-License-Identifier: MIT
set -eu

if [ "$#" -ne 1 ]; then
    echo "Usage: $0 OUTPUT_DIRECTORY" >&2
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

mkdir -p "$1"
out=$(CDPATH= cd -- "$1" && pwd)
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

for unit in "$lib/c/ports/atmega328p/spi-sensor-circuit.c" "$lib/c/core/i2c_gpio.c" \
    "$lib/c/core/spi_peripherals.c" "$lib/c/core/circuit_devices.c"; do
    compile "$unit" -ansi -DCRISP_I2C_DISPLAY_SENSORS_ONLY -DF_CPU=16000000UL \
        -DPB1=1 -DPB2=2 -DPB3=3 -DPB4=4 -DPB5=5 -DPC4=4 -DPC5=5 \
        -I"$lib/include" -I"$platform/probe-include"
done

# The compact ACK AVR link keeps only the named wrappers used by the fixture.
# These functions all delegate to the same board provider as the C builds.
for surface in "$lib/c/core/circuit_api.c" "$lib/bindings/ack/circuit_basic.c"; do
    awk '
        /^#include/ { print }
        /^(int|void) clb?(matrix(select|begin|test|row)|adc(select|readsingle|readdifferential)|light(begin|sample|lowbyte|highbyte)|angle(raw|filtered|magnetstatus|gain|magnitude)|oledpage(begin|write))\(/ { keep=1; count++ }
        keep { print }
        /^}/ { keep=0 }
        END { if (count != 18 || keep) exit 1 }
    ' "$surface" > "${surface##*/}"
    compile "${surface##*/}" -ansi -I"$lib/include"
done

for unit in boot console-probe-runtime probe-begin probe-end probe-pascal-entry; do
    "$assembler" -u -o "$unit.o" "$platform/$unit.s"
done
# Reuse the ACK pilot's startup and UART receipt with the bus labels.
sed -e 's/motorok/busok/g' -e 's/motorerror/buserror/g' -e 's/MOTOR/BUS/g' \
    "$platform/l293d-probe-runtime.s" > ack-bus-runtime.s
"$assembler" -u -o ack-bus-runtime.o ack-bus-runtime.s
"$assembler" -u -o libem.o "$source_tree/mach/avr/libem/libem.s"

compile "$examples/spi-sensors-ack.bas"
compile "$examples/spi-sensors.p" -Rpc-B1

for image in ack-basic ack-pascal; do
    case "$image" in
        ack-basic) set -- spi-sensors-ack.bas.o circuit_basic.c.o ;;
        ack-pascal) set -- probe-pascal-entry.o spi-sensors.p.o ;;
    esac
    "$ACKDIR/lib/ack/em_led" -a0:2 -a1:2 -a2:2 -a3:8 -b0:0 -b2:0x100 -o "$image.out" \
        boot.o probe-begin.o "$@" ack-bus-runtime.o console-probe-runtime.o \
        spi-sensor-circuit.c.o i2c_gpio.c.o spi_peripherals.c.o circuit_devices.c.o \
        circuit_api.c.o libem.o probe-end.o
    "$ACKDIR/bin/aout2hex" -b 0 -r "$image.out" "$out/$image.hex"
    end_bss=$("$ACKDIR/bin/anm" -n "$image.out" | awk '$NF == "endbss" { print $1 }')
    printf '%s: %d bytes static SRAM including alignment\n' "$image" "$((0x$end_bss - 0x100))"
done
