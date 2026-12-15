#!/bin/sh
# SPDX-License-Identifier: MIT
set -eu
if [ "$#" -lt 2 ] || [ "$#" -gt 3 ]; then
    echo "Usage: $0 PROGRAM.p OUTPUT_DIRECTORY [core|controls|sensing|analog|sound|signals|eeprom|rgb|pir|servo|infrared|rfid|nrf24]" >&2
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

profile=${3:-core}
case "$profile" in
    core)
        define=-DCRISP_QMI8658C_RAW_ONLY
        set -- "$root/c/core/ds1307.c" "$root/c/core/qmi8658c.c" "$root/c/core/seven_segment.c"
        ;;
    controls)
        define=-DCRISP_UNO_KIT_CONSOLE_ONLY
        set -- "$root/c/ports/atmega328p/uno-kit-controls.c" "$root/c/core/hd44780_gpio.c" \
            "$root/c/core/uno_kit.c" "$root/examples/circuit/atmega328p/ack-pascal-array.c"
        ;;
    sensing)
        define=-DCRISP_UNO_KIT_CONSOLE_ONLY
        set -- "$root/c/ports/atmega328p/uno-kit-sensing.c" "$root/c/core/uno_kit.c"
        ;;
    analog)
        define=-DCRISP_UNO_KIT_CONSOLE_ONLY
        set -- "$root/c/ports/atmega328p/uno-kit-analog.c" "$root/c/core/analog_kit.c"
        ;;
    sound)
        define=-DCRISP_UNO_KIT_CONSOLE_ONLY
        set -- "$root/c/ports/atmega328p/uno-kit-sound.c" "$root/c/core/sound.c" \
            "$root/c/ports/atmega328p/uno-kit-analog.c" "$root/c/core/analog_kit.c"
        ;;
    signals)
        define=-DCRISP_UNO_KIT_CONSOLE_ONLY
        set -- "$root/c/ports/atmega328p/uno-kit-signals.c"
        ;;
    eeprom)
        define=-DCRISP_UNO_KIT_CONSOLE_ONLY
        set -- "$root/c/ports/atmega328p/uno-kit-eeprom.c"
        ;;
    rgb)
        define=-DCRISP_UNO_KIT_CONSOLE_ONLY
        set -- "$root/c/ports/atmega328p/uno-kit-rgb.c" "$root/c/core/rgb_led.c"
        ;;
    pir)
        define=-DCRISP_UNO_KIT_CONSOLE_ONLY
        set -- "$root/c/ports/atmega328p/uno-kit-pir.c" "$root/c/core/pir.c"
        ;;
    servo)
        define=-DCRISP_UNO_KIT_CONSOLE_ONLY
        set -- "$root/c/ports/atmega328p/uno-kit-servo.c"
        ;;
    nrf24)
        define=-DCRISP_UNO_KIT_CONSOLE_ONLY
        set -- "$root/c/ports/atmega328p/uno-kit-nrf24.c" "$root/c/core/nrf24.c"
        ;;
    infrared)
        define=-DCRISP_UNO_KIT_CONSOLE_ONLY
        set -- "$root/c/ports/atmega328p/uno-kit-infrared.c" "$root/c/core/ir_nec.c"
        ;;
    rfid)
        define=-DCRISP_UNO_KIT_CONSOLE_ONLY
        set -- "$root/c/ports/atmega328p/uno-kit-rfid.c" "$root/c/core/mfrc522.c"
        ;;
    *) echo "Unknown Uno kit provider: $profile" >&2; exit 2 ;;
esac
for unit in "$root/c/ports/atmega328p/uno-kit-circuit.c" "$root/c/core/i2c_gpio.c" "$@"; do
    compile "$unit" -ansi "$define" -DCRISP_I2C_GPIO_CPU_PACES_PINS \
        -DF_CPU=16000000UL -DPC4=4 -DPC5=5 -I"$root/include" -I"$platform/probe-include"
done
compile "$program" -Rpc-B1
if [ "$profile" = controls ]; then
    cp "$platform/boot.s" boot.s
    cat >> boot.s <<'ASM'
.define crisp_avr_rom_start
.sect .rom
crisp_avr_rom_start:
ASM
    "$assembler" -u -o boot.o boot.s
    "$assembler" -u -o ack-array.o "$root/examples/circuit/atmega328p/ack-uno-kit-array.s"
    set -- ack-array.o
elif [ "$profile" = eeprom ]; then
    "$assembler" -u -o boot.o "$platform/boot.s"
    "$assembler" -u -o eeprom-strobe.o "$root/c/ports/atmega328p/uno-kit-eeprom-ack.s"
    set -- eeprom-strobe.o
else
    "$assembler" -u -o boot.o "$platform/boot.s"
    set --
fi
"$assembler" -u -o probe-begin.o "$platform/probe-begin.s"
"$assembler" -u -o probe-end.o "$platform/probe-end.s"
"$assembler" -u -o console.o "$platform/console-probe-runtime.s"
"$assembler" -u -o kit-runtime.o "$root/examples/circuit/atmega328p/ack-uno-kit-runtime.s"
"$assembler" -u -o libem.o "$source_tree/mach/avr/libem/libem.s"
"$ACKDIR/lib/ack/em_led" -a0:2 -a1:2 -a2:2 -a3:8 -b0:0 -b2:0x100 -o "$name.out" \
    boot.o probe-begin.o "$name.p.o" kit-runtime.o console.o \
    ./*.c.o "$@" libem.o probe-end.o
if [ "$profile" = controls ]; then
    rom_start=$("$ACKDIR/bin/anm" -n "$name.out" | awk '$NF == "crisp_avr_rom_start" { print $1 }')
    if [ -z "$rom_start" ] || [ "$((0x$rom_start))" -lt "$((0x900))" ]; then
        echo "The Pascal string reader requires program literals above SRAM addresses" >&2
        exit 1
    fi
fi
"$ACKDIR/bin/aout2hex" -b 0 -r "$name.out" "$out/$name.hex"
