#!/bin/sh
# SPDX-License-Identifier: MIT
set -eu
exec "$(dirname -- "$0")/build-atmega328p-ack-circuit.sh" spi-sensors "$@"
