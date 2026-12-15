#!/bin/sh
# SPDX-License-Identifier: MIT
set -eu
exec "$(dirname -- "$0")/build-uno-kit-ack.sh" "$@"
