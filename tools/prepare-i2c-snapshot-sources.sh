#!/bin/sh
# SPDX-License-Identifier: MIT
set -eu

if [ "$#" -ne 3 ]; then
    echo "Usage: $0 SOURCE_OUTPUT SCL SDA" >&2
    exit 2
fi
lib=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
source=$lib/examples/circuit/atmega328p/sensor-snapshots
output=$1
scl=$2
sda=$3
mkdir -p "$output"
sed "s/scl% = 19: sda% = 18/scl% = $scl: sda% = $sda/" "$source.bas" > "$output/sensor-snapshots.bas"
sed "s/sample.sensors 19 18/sample.sensors $scl $sda/" "$source.lgo" > "$output/sensor-snapshots.lgo"
sed -e "s/const scl := 19/const scl := $scl/" -e "s/const sda := 18/const sda := $sda/" \
    "$source.cow" > "$output/sensor-snapshots.cow"
sed "s/const scl = 19; sda = 18/const scl = $scl; sda = $sda/" "$source.p" > "$output/sensor-snapshots.p"
sed "s/SCL%=19: SDA%=18/SCL%=$scl: SDA%=$sda/" "$source-ack.bas" > "$output/sensor-snapshots-ack.bas"
