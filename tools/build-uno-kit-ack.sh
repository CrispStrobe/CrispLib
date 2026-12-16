#!/bin/sh
# SPDX-License-Identifier: MIT
set -eu
if [ "$#" -lt 2 ] || [ "$#" -gt 3 ]; then
    echo "Usage: $0 PROGRAM.p|PROGRAM.c OUTPUT_DIRECTORY [core|controls|encoder|sensing|analog|sound|signals|eeprom|rgb|pir|servo|infrared|infrared-tx|rfid|nrf24|nrf24-network|nrf24-queue|nrf24-full|max7219]" >&2
    exit 2
fi
: "${ACK_AVR_OBJ:?Set ACK_AVR_OBJ to the built ACK EM22 and AVR tools}"
: "${ACK_AVR_SOURCE:?Set ACK_AVR_SOURCE to the matching ACK checkout}"
root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
program=$(CDPATH= cd -- "$(dirname -- "$1")" && pwd)/$(basename -- "$1")
language=${program##*.}
case "$language" in
    p|c) name=$(basename -- "$program" ".$language") ;;
    *) echo "Expected an ACK Pascal (.p) or C (.c) program" >&2; exit 2 ;;
esac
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
    stem=$1
    unit=$2
    shift 2
    "$ack" -mem22 -O "$@" -c "$unit" -o "$stem.em"
    "$mcg" "$stem.em" > "$stem.s"
    "$assembler" -u -o "$stem.o" "$stem.s"
}

profile=${3:-core}
capture_define=
case "$profile" in
    core)
        define=-DCRISP_QMI8658C_RAW_ONLY
        set -- "$root/c/core/ds1307.c" "$root/c/core/qmi8658c.c" "$root/c/core/seven_segment.c"
        ;;
    controls)
        define=-DCRISP_UNO_KIT_CONSOLE_ONLY
        set -- "$root/c/ports/atmega328p/uno-kit-controls.c" "$root/c/core/hd44780_gpio.c" \
            "$root/c/core/uno_kit.c"
        if [ "$language" = p ]; then
            set -- "$@" "$root/examples/circuit/atmega328p/ack-pascal-array.c"
        fi
        ;;
    sensing)
        define=-DCRISP_UNO_KIT_CONSOLE_ONLY
        set -- "$root/c/ports/atmega328p/uno-kit-sensing.c" "$root/c/core/uno_kit.c"
        ;;
    encoder)
        define=-DCRISP_UNO_KIT_CONSOLE_ONLY
        capture_define=-DCRISP_UNO_ENCODER_CAPTURE
        set -- "$root/c/ports/atmega328p/uno-kit-controls.c" "$root/c/core/hd44780_gpio.c" \
            "$root/c/core/uno_kit.c"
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
    nrf24|nrf24-network|nrf24-queue|nrf24-full)
        define=-DCRISP_UNO_KIT_CONSOLE_ONLY
        # Each smaller radio profile retains only its selected entry points.
        # nrf24-full retains all entry points with a Timer 1 console.
        capture_define=-DCRISP_NRF24_ACK_LEGACY
        case "$profile" in
            nrf24-network) capture_define=-DCRISP_NRF24_ACK_NETWORK ;;
            nrf24-queue) capture_define=-DCRISP_NRF24_ACK_QUEUE ;;
            nrf24-full) capture_define=-DCRISP_UNO_KIT_TIMER_CONSOLE ;;
        esac
        set -- "$root/c/ports/atmega328p/uno-kit-nrf24.c" "$root/c/core/nrf24.c"
        ;;
    max7219)
        define=-DCRISP_UNO_KIT_CONSOLE_ONLY
        set -- "$root/c/ports/atmega328p/uno-kit-max7219.c" "$root/c/core/spi_peripherals.c"
        ;;
    infrared)
        define=-DCRISP_UNO_KIT_CONSOLE_ONLY
        set -- "$root/c/ports/atmega328p/uno-kit-infrared.c" "$root/c/core/ir_nec.c"
        ;;
    infrared-tx)
        define=-DCRISP_UNO_KIT_CONSOLE_ONLY
        set -- "$root/c/ports/atmega328p/uno-kit-infrared-tx.c" "$root/c/core/ir_nec_encode.c"
        ;;
    rfid)
        define=-DCRISP_UNO_KIT_CONSOLE_ONLY
        set -- "$root/c/ports/atmega328p/uno-kit-rfid.c" "$root/c/core/mfrc522.c"
        ;;
    *) echo "Unknown Uno kit provider: $profile" >&2; exit 2 ;;
esac
# The radio-only console needs Timer 1 and UART. Omitting the unused I²C
# object leaves room for both the RF24 network and TX queue entry points.
if [ "$profile" != nrf24-full ]; then
    set -- "$root/c/core/i2c_gpio.c" "$@"
fi
for unit in "$root/c/ports/atmega328p/uno-kit-circuit.c" "$@"; do
    compile "$(basename -- "$unit")" "$unit" -ansi "$define" ${capture_define:+"$capture_define"} -DCRISP_I2C_GPIO_CPU_PACES_PINS \
        -DF_CPU=16000000UL -DPC4=4 -DPC5=5 -I"$root/include" -I"$platform/probe-include"
done
if [ "$language" = p ]; then
    compile program-entry "$program" -Rpc-B1
    runtime=$root/examples/circuit/atmega328p/ack-uno-kit-runtime.s
else
    compile program-entry "$program" -ansi -Dmain=crisp_avr_program -I"$root/include"
    sed 's/_m_a_i_n/crisp_avr_program/g' "$root/examples/circuit/atmega328p/ack-uno-kit-runtime.s" > kit-c-runtime.s
    runtime=kit-c-runtime.s
fi
if [ "$profile" = controls ] && [ "$language" = p ]; then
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
"$assembler" -u -o kit-runtime.o "$runtime"
"$assembler" -u -o libem.o "$source_tree/mach/avr/libem/libem.s"
vectors=
if [ "$profile" = encoder ]; then
    vectors=encoder-irq.o
    "$assembler" -u -o "$vectors" "$root/examples/circuit/atmega328p/ack-uno-kit-encoder-irq.s"
fi
"$ACKDIR/lib/ack/em_led" -a0:2 -a1:2 -a2:2 -a3:8 -b0:0 -b2:0x100 -o "$name.out" \
    ${vectors:+"$vectors"} boot.o probe-begin.o program-entry.o kit-runtime.o console.o \
    ./*.c.o "$@" libem.o probe-end.o
if [ "$profile" = controls ] && [ "$language" = p ]; then
    rom_start=$("$ACKDIR/bin/anm" -n "$name.out" | awk '$NF == "crisp_avr_rom_start" { print $1 }')
    if [ -z "$rom_start" ] || [ "$((0x$rom_start))" -lt "$((0x900))" ]; then
        echo "The Pascal string reader requires program literals above SRAM addresses" >&2
        exit 1
    fi
fi
if [ "$profile" = nrf24-full ]; then
    "$ACKDIR/bin/anm" -n "$name.out" > symbols
    end_rom=$(awk '$NF == "endrom" { print $1 }' symbols)
    begin_data=$(awk '$NF == "begdata" { print $1 }' symbols)
    end_data=$(awk '$NF == "enddata" { print $1 }' symbols)
    end_bss=$(awk '$NF == "endbss" { print $1 }' symbols)
    flash_bytes=$((0x$end_rom + 0x$end_data - 0x$begin_data))
    if [ "$flash_bytes" -gt 32256 ]; then
        echo "Firmware uses $flash_bytes bytes and exceeds the Uno R3 application flash (32256 bytes)" >&2
        exit 1
    fi
    if [ "$flash_bytes" -gt 30720 ]; then
        echo "Firmware uses $flash_bytes bytes and exceeds the classic Nano application flash (30720 bytes)" >&2
    fi
    printf '%s: %d bytes static SRAM including alignment\n' "$name" "$((0x$end_bss - 0x$begin_data))"
fi
"$ACKDIR/bin/aout2hex" -b 0 -r "$name.out" "$out/$name.hex"
