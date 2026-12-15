#!/bin/sh
# SPDX-License-Identifier: MIT
set -eu
if [ "$#" -lt 2 ] || [ "$#" -gt 3 ]; then
    echo "Usage: $0 PROGRAM.lgo OUTPUT_DIRECTORY [controls|encoder|max7219|analog|nrf24|infrared-tx]" >&2
    exit 2
fi
: "${LOGOC:?Set LOGOC to the compact Logo compiler with Circuit enabled}"
root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
program=$1
out=$2
name=$(basename -- "$program" .lgo)
cc=${AVR_CC:-avr-gcc}
objcopy=${AVR_OBJCOPY:-avr-objcopy}
port=$root/c/ports/atmega328p
core=$root/c/core
profile=${3:-controls}
capture_define=
case "$profile" in
    controls|encoder)
        set -- "$port/uno-kit-controls.c" "$port/uno-kit-controls-logo.c" \
            "$core/hd44780_gpio.c" "$core/uno_kit.c"
        if [ "$profile" = encoder ]; then capture_define=-DCRISP_UNO_ENCODER_CAPTURE; fi
        ;;
    max7219)
        set -- "$port/uno-kit-max7219.c" "$port/uno-kit-max7219-logo.c" "$core/spi_peripherals.c"
        ;;
    analog)
        set -- "$port/uno-kit-analog.c" "$port/uno-kit-analog-logo.c" "$core/analog_kit.c" \
            "$port/uno-kit-sound.c" "$core/sound.c"
        ;;
    nrf24)
        set -- "$port/uno-kit-nrf24.c" "$port/uno-kit-nrf24-logo.c" "$core/nrf24.c"
        ;;
    infrared-tx)
        set -- "$port/uno-kit-infrared-tx.c" "$port/uno-kit-infrared-tx-logo.c" "$core/ir_nec_encode.c"
        ;;
    *) echo "Unknown Uno kit Logo provider: $profile" >&2; exit 2 ;;
esac
mkdir -p "$out"

"$LOGOC" --target c89 "$program" -o "$out/$name.c"
"$cc" -mmcu=atmega328p -DF_CPU=16000000UL -Os -ffunction-sections -fdata-sections \
    -Dmain=crisp_avr_program -I"$root" -I"$root/include" \
    -c "$out/$name.c" -o "$out/$name.o"
"$cc" -mmcu=atmega328p -DF_CPU=16000000UL -Os -ffunction-sections -fdata-sections \
    -DCRISP_UNO_KIT_CONSOLE_ONLY ${capture_define:+"$capture_define"} -Wl,--gc-sections -I"$root/include" \
    "$out/$name.o" "$root/examples/circuit/atmega328p/main.c" \
    "$port/uno-kit-circuit.c" "$core/i2c_gpio.c" "$@" -o "$out/$name.elf"
"$objcopy" -O ihex -R .eeprom "$out/$name.elf" "$out/$name.hex"
