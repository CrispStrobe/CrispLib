#!/bin/sh
# SPDX-License-Identifier: MIT
set -eu

if [ "$#" -ne 1 ]; then
    echo "Usage: $0 OUTPUT_DIRECTORY" >&2
    exit 2
fi
exec "$(dirname -- "$0")/build-atmega328p-circuit.sh" "$1" spi-sensors
