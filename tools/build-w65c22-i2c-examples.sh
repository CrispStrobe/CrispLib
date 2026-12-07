#!/bin/sh
# SPDX-License-Identifier: MIT
set -eu

if [ "$#" -lt 1 ] || [ "$#" -gt 2 ]; then
    echo "Usage: $0 OUTPUT_DIRECTORY [peripherals|sensor-snapshots|spi-sensors]" >&2
    exit 2
fi
: "${ACK:?Set ACK to the eater65c02-capable ACK executable}"
: "${ACK_EATER_DESCR:?Set ACK_EATER_DESCR to the installed ACK eater65c02 descriptor}"
: "${CRISPBASIC:?Set CRISPBASIC to the CrispBASIC CLI}"
: "${LOGOC:?Set LOGOC to the compact Logo compiler with Circuit enabled}"
: "${COWGOL_SOURCE:?Set COWGOL_SOURCE to the Cowgol checkout}"
: "${MOS_EATER_CLANG:?Set MOS_EATER_CLANG to the LLVM-MOS Eater compiler}"

lib=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
examples=$lib/examples/circuit/via-i2c
port=$lib/c/ports/w65c22
core=$lib/c/core
cowgol_host_cc=${COWGOL_HOST_CC:-cc}
program=${2:-peripherals}
mkdir -p "$1"
cd "$1"
out=$(pwd)
work=$(mktemp -d "$out/w65c22-i2c-build.XXXXXXXX")
cd "$work"

# Place the ROM image of initialized RAM after the larger I²C program.
# ACK relocates the startup copy address and rejects overlaps with this layout.
sed 's/-b7:0xF000/-b7:0xFC00/' "$ACK_EATER_DESCR" > via65c02
case "$program" in
    peripherals)
        set -- "$port/i2c-circuit.c" "$core/i2c_peripherals.c" "$core/pcf8574.c" "$core/hd44780.c"
        ;;
    sensor-snapshots)
        set -- "$port/i2c-sensor-circuit.c" "$core/i2c_sensors.c"
        ;;
    spi-sensors)
        spi_define=-DCRISP_VIA_SPI
        compact_devices=-DCRISP_I2C_DISPLAY_SENSORS_ONLY
        ack_spi_assembly=spi-transfer-ack.s
        mos_spi_assembly=$port/spi-transfer.S
        "$cowgol_host_cc" -E -P -x assembler-with-cpp -DCRISP_VIA_ACK_T2 -DCRISP_VIA_BASE=0x7ff0 \
            "$port/spi-transfer.S" -o "$ack_spi_assembly"
        set -- "$port/spi-sensor-circuit.c" "$port/spi.c" "$core/circuit_devices.c" "$core/spi_peripherals.c"
        ;;
    *)
        echo "Unknown W65C22 I2C example: $program" >&2
        exit 2
        ;;
esac
set -- "$port/i2c.c" "$@"
"$cowgol_host_cc" -E -P -x assembler-with-cpp -DCRISP_VIA_ACK_T2 -DCRISP_VIA_BASE=0x7ff0 \
    ${spi_define:+"$spi_define"} \
    "$port/i2c-transfer.S" -o i2c-transfer-ack.s
ack_via() {
    "$ACK" -m./via65c02 -ansi -O2 -DCRISP_VIA_BASE=0x7ff0 -DCRISP_VIA_ACK_T2 -DCRISP_VIA_FAST_I2C \
        ${spi_define:+"$spi_define"} ${compact_devices:+"$compact_devices"} \
        -I"$lib/include" "$@" "$port/t2-gpascal.s" i2c-transfer-ack.s \
        ${ack_spi_assembly:+"$ack_spi_assembly"}
}
ack_via -.bas -DCRISP_W65C22_I2C "$examples/$program-ack.bas" \
    "$lib/examples/circuit/via-ack-basic-console.c" "$port/ack-basic.c" "$@" -o "$out/ack-basic.rom"
if [ "$program" = sensor-snapshots ]; then
    ack_via -.p "$examples/$program.p" "$examples/pascal-console.c" \
        "$examples/sensor-console.c" "$@" -o "$out/pascal.rom"
else
    ack_via -.p "$examples/$program.p" "$examples/pascal-console.c" "$@" -o "$out/pascal.rom"
fi

"$CRISPBASIC" compile "$examples/$program.bas" --target eater6502 \
    --allow-crisplib-circuit --emit-c -o crispbasic.c
"$LOGOC" --target c89 "$examples/$program.lgo" -o logo.c
python3 "$COWGOL_SOURCE/scripts/compile.py" "$examples/$program.cow" \
    --bootstrap-cc "$cowgol_host_cc" --cc "$cowgol_host_cc" --profile embedded-console \
    --ram-size 1024 --emit c -I "$lib/bindings/cowgol/cgen" -o cowgol.c
for language in crispbasic logo cowgol; do
    "$MOS_EATER_CLANG" -Os -I"$lib" -I"$lib/include" -Dmain=crisp_i2c_program \
        -c "$language.c" -o "$language.o"
    "$MOS_EATER_CLANG" -Os -I"$lib/include" -DCRISP_VIA_FAST_I2C -DCRISP_VIA_BASE=0x6000 \
        ${spi_define:+"$spi_define"} ${mos_spi_assembly:+"$mos_spi_assembly"} \
        ${compact_devices:+"$compact_devices"} \
        "$language.o" "$examples/main.c" "$port/i2c-transfer.S" \
        "$lib/examples/circuit/via-llvm-mos-console.c" "$@" -o "$out/$language.rom"
done
