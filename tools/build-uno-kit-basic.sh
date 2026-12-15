#!/bin/sh
# SPDX-License-Identifier: MIT
set -eu
if [ "$#" -lt 2 ] || [ "$#" -gt 3 ]; then
    echo "Usage: $0 PROGRAM.bas OUTPUT_DIRECTORY [encoder]" >&2
    exit 2
fi
: "${CRISPBASIC:?Set CRISPBASIC to the CrispBASIC CLI}"
root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
program=$1
out=$2
name=$(basename -- "$program" .bas)
cc=${AVR_CC:-avr-gcc}
objcopy=${AVR_OBJCOPY:-avr-objcopy}
capture_define=
case "${3:-default}" in
    default) ;;
    encoder) capture_define=-DCRISP_UNO_ENCODER_CAPTURE ;;
    *) echo "Unknown Uno kit CrispBASIC profile: $3" >&2; exit 2 ;;
esac
mkdir -p "$out"
"$CRISPBASIC" compile "$program" --target native --numeric-profile portable-integer \
    --allow-crisplib-circuit --crisplib-circuit-api "$root/bindings/circuit/uno-kit-native.json" \
    --emit-c -o "$out/$name.c"
"$cc" -mmcu=atmega328p -DF_CPU=16000000UL -Os -ffunction-sections -fdata-sections \
    -Dmain=crisp_avr_program -Werror=implicit-function-declaration -I"$root/include" \
    -include crisp/uno_kit_language.h -include crisp/uno_kit_rfid.h -include crisp/uno_kit_infrared.h \
    -include crisp/uno_kit_infrared_tx.h \
    -include crisp/uno_kit_controls.h -include crisp/uno_kit_sensing.h -include crisp/uno_kit_nrf24.h \
    -include crisp/uno_kit_analog.h -include crisp/uno_kit_signals.h -include crisp/uno_kit_eeprom.h \
    -include crisp/uno_kit_rgb.h -include crisp/uno_kit_pir.h -include crisp/uno_kit_servo.h \
    -include crisp/uno_kit_sound.h -include crisp/uno_kit_max7219.h \
    -c "$out/$name.c" -o "$out/$name.o"
"$cc" -mmcu=atmega328p -DF_CPU=16000000UL -Os -ffunction-sections -fdata-sections -Wl,--gc-sections \
    ${capture_define:+"$capture_define"} \
    -I"$root/include" "$out/$name.o" "$root/examples/circuit/atmega328p/main.c" \
    "$root/c/ports/atmega328p/uno-kit-circuit.c" "$root/c/core/i2c_gpio.c" \
    "$root/c/core/ds1307.c" "$root/c/core/qmi8658c.c" "$root/c/core/seven_segment.c" \
    "$root/c/ports/atmega328p/uno-kit-infrared.c" "$root/c/core/ir_nec.c" \
    "$root/c/ports/atmega328p/uno-kit-infrared-tx.c" "$root/c/core/ir_nec_encode.c" \
    "$root/c/ports/atmega328p/uno-kit-rfid.c" "$root/c/core/mfrc522.c" \
    "$root/c/ports/atmega328p/uno-kit-controls.c" "$root/c/core/hd44780_gpio.c" "$root/c/core/uno_kit.c" \
    "$root/c/ports/atmega328p/uno-kit-sensing.c" \
    "$root/c/ports/atmega328p/uno-kit-nrf24.c" "$root/c/core/nrf24.c" \
    "$root/c/ports/atmega328p/uno-kit-analog.c" "$root/c/core/analog_kit.c" \
    "$root/c/ports/atmega328p/uno-kit-signals.c" "$root/c/ports/atmega328p/uno-kit-eeprom.c" \
    "$root/c/ports/atmega328p/uno-kit-rgb.c" "$root/c/core/rgb_led.c" \
    "$root/c/ports/atmega328p/uno-kit-pir.c" "$root/c/core/pir.c" \
    "$root/c/ports/atmega328p/uno-kit-servo.c" \
    "$root/c/ports/atmega328p/uno-kit-sound.c" "$root/c/core/sound.c" \
    "$root/c/ports/atmega328p/uno-kit-max7219.c" "$root/c/core/spi_peripherals.c" \
    -o "$out/$name.elf"
"$objcopy" -O ihex -R .eeprom "$out/$name.elf" "$out/$name.hex"
