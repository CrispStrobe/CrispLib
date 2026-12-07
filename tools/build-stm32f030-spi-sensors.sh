#!/bin/sh
# SPDX-License-Identifier: MIT
exec "$(dirname -- "$0")/build-stm32f030-circuit.sh" spi-sensors "$@"
