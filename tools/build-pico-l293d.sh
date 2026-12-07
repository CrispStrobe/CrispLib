#!/bin/sh
# SPDX-License-Identifier: MIT
exec "$(dirname -- "$0")/build-pico-circuit.sh" l293d "$@"
