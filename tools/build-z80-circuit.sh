#!/bin/sh
# SPDX-License-Identifier: MIT
set -eu

if [ "$#" -ne 2 ]; then
    echo "Usage: $0 spi-sensors|sensor-snapshots OUTPUT_DIRECTORY" >&2
    exit 2
fi
: "${ACK:?Set ACK to the CP/M-capable ACK executable}"
: "${CRISPBASIC:?Set CRISPBASIC to the CrispBASIC CLI}"
: "${LOGOC:?Set LOGOC to the compact Logo compiler with Circuit enabled}"
: "${COWGOL_SOURCE:?Set COWGOL_SOURCE to the Cowgol checkout}"
lib=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
examples=$lib/examples/circuit/z80-spi
port=$lib/c/ports/z80-latch
core=$lib/c/core
scenario=$1
case "$scenario" in spi-sensors|sensor-snapshots) ;; *) echo "Unknown Z80 example: $scenario" >&2; exit 2 ;; esac
mkdir -p "$2"
cd "$2"
out=$(pwd)
work=$(mktemp -d "$out/z80-circuit-build.XXXXXXXX")
cd "$work"
sources=$examples

if [ "$scenario" = sensor-snapshots ]; then
    sources=$out/snapshot-source
    "$lib/tools/prepare-i2c-snapshot-sources.sh" "$sources" 14 15
    # The EM22 Cowgol console uses print/print_nl.
    sed -e '/include "brickwright.coh";/d' \
        -e 's/bw_print_text("SENSOR FAULT");/if actual == -7 then print("SENSOR FAULT -7"); end if;/' \
        -e 's/bw_print_number(actual as int32);/if actual == -8 then print("SENSOR FAULT -8"); end if; if actual == -9 then print("SENSOR FAULT -9"); end if; print_nl();/' \
        -e 's/bw_print_text("SENSOR ERROR");/print("SENSOR ERROR"); print_nl();/' \
        -e 's/bw_print_text("SENSOR OK");/print("SENSOR OK"); print_nl();/' \
        "$sources/$scenario.cow" > snapshots.cow
    mv snapshots.cow "$sources/$scenario.cow"

    # Keep only this fixture family when linking with ACK's whole-object linker.
    for source in "$core/circuit_api.c" "$lib/bindings/ack/circuit_basic.c"; do
        awk '
            /^#include/ { print }
            /^(int|void) clb?(tcs34725|ina219|mpu6050|veml7700|sgp30)/ { keep=1; count++ }
            keep { print }
            /^}/ { keep=0 }
            END { if (count != 26 || keep) exit 1 }
        ' "$source" > "${source##*/}"
    done
    # Retain exactly the public Logo procedures this CP/M lesson calls.
    awk '
        NR == FNR {
            for (i = 1; i < NF; i++) {
                if ($i ~ /^\(cl[a-z0-9]+$/) used[substr($i, 2)] = 1
            }
            next
        }
        /^to / { keep=($2 in used) }
        keep { print }
        /^end$/ && keep { print ""; keep=0 }
    ' "$examples/$scenario.lgo" "$lib/bindings/circuit/peripherals.lgo" > logo.lgo
    cat "$examples/$scenario.lgo" >> logo.lgo
fi

cpm_circuit() {
    case "$scenario" in
        spi-sensors)
            set -- -DCRISP_I2C_DISPLAY_SENSORS_ONLY "$@" "$port/spi-sensor-circuit.c" \
                "$port/spi-i80.s" "$core/i2c_gpio.c" "$core/spi_peripherals.c" "$core/circuit_devices.c"
            ;;
        sensor-snapshots)
            set -- "$@" "$port/i2c-snapshot-circuit.c" "$port/i2c-i80.s" "$core/i2c_sensors.c" "$work/circuit_api.c"
            ;;
    esac
    "$ACK" -mcpm -O -I"$lib" -I"$lib/include" -DCRISP_I2C_GPIO_CPU_PACES_PINS \
        "$@" "$port/i80.s"
}

if [ "$scenario" = sensor-snapshots ]; then
    cpm_circuit -.bas "$sources/$scenario-ack.bas" "$work/circuit_basic.c" -o "$out/ack-basic.com"
    cpm_circuit -.p "$sources/$scenario.p" "$examples/sensor-report.c" -o "$out/pascal.com"
    "$CRISPBASIC" compile "$sources/$scenario.bas" --target cpm8080 --allow-crisplib-circuit \
        --crisplib-circuit-api "$lib/bindings/circuit/basic-native.json" --emit-c -o crispbasic.c
    "$LOGOC" --target c89 logo.lgo -o logo.c
else
    cpm_circuit -.bas "$sources/$scenario-ack.bas" -o "$out/ack-basic.com"
    cpm_circuit -.p "$sources/$scenario.p" -o "$out/pascal.com"
    "$CRISPBASIC" compile "$sources/$scenario.bas" --target cpm8080 --allow-crisplib-circuit --emit-c -o crispbasic.c
    "$LOGOC" --target c89 "$sources/$scenario.lgo" -o logo.c
fi

mkdir provider
cd provider
cpm_circuit -c
set --
for file in ./*.o; do
    set -- "$@" --link "$file"
done
python3 "$COWGOL_SOURCE/scripts/build-em.py" --model em22 --target cpm --ack "$ACK" -O \
    -I "$lib/bindings/cowgol/em22" -I "$lib/bindings/circuit" "$@" -o "$out/cowgol.com" "$sources/$scenario.cow"

cd "$work"
for consumer in crispbasic logo; do
    "$ACK" -mcpm -O -ansi -Dmain=crisp_program_main -I"$lib" -I"$lib/include" \
        "$consumer.c" "$examples/cpm-example-stack.s" provider/*.o -o "$out/$consumer.com"
done
