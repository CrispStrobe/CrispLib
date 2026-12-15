#!/bin/sh
# SPDX-License-Identifier: MIT
set -eu

if [ "$#" -ne 2 ]; then
    echo "Usage: $0 BW_BOARD_PACKAGE_DIR OUTPUT_DIRECTORY" >&2
    exit 2
fi
: "${ACK_AVR_OBJ:?Set ACK_AVR_OBJ to the built ACK EM22 and AVR tools}"
: "${ACK_AVR_SOURCE:?Set ACK_AVR_SOURCE to the matching ACK checkout}"
: "${COWGOL_SOURCE:?Set COWGOL_SOURCE to the Cowgol checkout}"

root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
board=$(CDPATH= cd -- "$1" && pwd)
mkdir -p "$2"
out=$(CDPATH= cd -- "$2" && pwd)
examples="$root/examples/circuit/atmega328p"
failed=0

run_fixture() {
    printf '\n%s · %s\n' "$1" "$2"
    if ! node "$root/tools/test-uno-kit-bw-board.mjs" "$board" "$2" "$3"; then
        failed=1
    fi
}

for fixture in lcd-entry max7219-chain keypad-hold encoder-capture; do
    case "$fixture" in
        lcd-entry) program=uno-kit-lcd-entry; ack_profile=lcd; cowgol_profile=controls ;;
        max7219-chain) program=uno-kit-max7219-chain; ack_profile=max7219; cowgol_profile=max7219 ;;
        keypad-hold) program=uno-kit-inputs-hold; ack_profile=keypad; cowgol_profile=controls ;;
        encoder-capture) program=uno-kit-encoder-capture; ack_profile=encoder; cowgol_profile=encoder ;;
    esac

    "$root/tools/build-uno-kit-ack-basic.sh" "$examples/$program-ack.bas" "$out/ack-basic" "$ack_profile"
    run_fixture 'ACK EM BASIC' "$fixture" "$out/ack-basic/$program-ack.hex"

    "$root/tools/build-uno-kit-cowgol.sh" "$examples/$program.cow" "$out/cowgol" "$cowgol_profile"
    run_fixture Cowgol "$fixture" "$out/cowgol/$program.hex"
done

exit "$failed"
