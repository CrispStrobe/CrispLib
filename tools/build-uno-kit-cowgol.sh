#!/bin/sh
# SPDX-License-Identifier: MIT
set -eu
if [ "$#" -lt 2 ] || [ "$#" -gt 3 ]; then
    echo "Usage: $0 PROGRAM.cow OUTPUT_DIRECTORY [controls|encoder|max7219]" >&2
    exit 2
fi
: "${COWGOL_SOURCE:?Set COWGOL_SOURCE to the Cowgol checkout}"
root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
program=$1
out=$2
name=$(basename -- "$program" .cow)
cc=${AVR_CC:-avr-gcc}
objcopy=${AVR_OBJCOPY:-avr-objcopy}
host_cc=${COWGOL_HOST_CC:-cc}
port=$root/c/ports/atmega328p
core=$root/c/core
profile=${3:-controls}
capture_define=
case "$profile" in
    controls|encoder)
        set -- "$port/uno-kit-controls.c" "$core/hd44780_gpio.c" "$core/uno_kit.c"
        if [ "$profile" = encoder ]; then capture_define=-DCRISP_UNO_ENCODER_CAPTURE; fi
        ;;
    max7219)
        set -- "$port/uno-kit-max7219.c" "$core/spi_peripherals.c"
        ;;
    *) echo "Unknown Uno kit Cowgol provider: $profile" >&2; exit 2 ;;
esac
mkdir -p "$out"

python3 "$COWGOL_SOURCE/scripts/compile.py" "$program" --bootstrap-cc "$host_cc" \
    --build-dir "${COWGOL_BUILD_DIR:-$out/.cowgol-tools}" --profile embedded-console \
    --ram-size 512 --emit c -I "$root/bindings/cowgol/cgen" -o "$out/$name.c"
"$cc" -mmcu=atmega328p -DF_CPU=16000000UL -Os -ffunction-sections -fdata-sections \
    -fno-strict-aliasing -fwrapv -Dmain=crisp_avr_program -I"$root/include" \
    -c "$out/$name.c" -o "$out/$name.o"
"$cc" -mmcu=atmega328p -DF_CPU=16000000UL -Os -ffunction-sections -fdata-sections \
    -DCRISP_UNO_KIT_CONSOLE_ONLY ${capture_define:+"$capture_define"} -Wl,--gc-sections \
    -Wl,--defsym=__TEXT_REGION_LENGTH__=30720 -Wl,--defsym=__DATA_REGION_LENGTH__=1536 \
    -I"$root/include" "$out/$name.o" "$root/examples/circuit/atmega328p/main.c" \
    "$port/uno-kit-circuit.c" "$core/i2c_gpio.c" "$@" -o "$out/$name.elf"
"$objcopy" -O ihex -R .eeprom "$out/$name.elf" "$out/$name.hex"
