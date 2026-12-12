#!/bin/sh
# SPDX-License-Identifier: MIT
set -eu
: "${1:?Pass an output directory for the micro:bit V2 ELF and HEX images}"
lib=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
example=$lib/examples/circuit/microbit-v2
mkdir -p -- "$1"

link_image() {
    source=$1
    output=$2
    shift 2
    "${ARM_CC:-arm-none-eabi-gcc}" -std=c99 -mcpu=cortex-m4 -mthumb -Os \
        -ffreestanding -fno-builtin -ffunction-sections -fdata-sections -Wall -Wextra \
        -Wl,--gc-sections -T "$example/flash.ld" -I "$lib/include" \
        "$example/startup.c" "$source" "$lib/c/ports/microbit-v2/gpio-circuit.c" \
        "$lib/c/core/circuit_api.c" "$lib/c/core/gpio.c" "$lib/c/core/l293d_circuit.c" \
        "$@" -lgcc -o "$output.elf"
    "${ARM_OBJCOPY:-arm-none-eabi-objcopy}" -O ihex "$output.elf" "$output.hex"
}

for program in button-led l293d; do
    link_image "$example/$program.c" "$1/$program" -nostdlib -Werror
done

if [ -n "${CRISPBASIC:-}" ]; then
    mkdir -p -- "$1/crispbasic"
    for program in button-led l293d; do
        output=$1/crispbasic/$program
        "$CRISPBASIC" compile "$example/$program.bas" --target native --numeric-profile portable-integer \
            --allow-crisplib-circuit --crisplib-circuit-api "$lib/bindings/circuit/basic-native.json" \
            --emit-c -o "$output.c"
        link_image "$output.c" "$output" -nostartfiles --specs=nano.specs --specs=nosys.specs
    done
fi

if [ -n "${LOGOC:-}" ]; then
    mkdir -p -- "$1/logo"
    for program in button-led l293d; do
        output=$1/logo/$program
        cat "$lib/bindings/circuit/peripherals.lgo" "$example/$program.lgo" > "$output.lgo"
        "$LOGOC" --target c89 "$output.lgo" -o "$output.c"
        link_image "$output.c" "$output" -fno-inline -nostartfiles --specs=nano.specs --specs=nosys.specs
    done
fi

if [ -n "${COWGOL_SOURCE:-}" ]; then
    mkdir -p -- "$1/cowgol"
    host_cc=${COWGOL_HOST_CC:-cc}
    for program in button-led l293d; do
        output=$1/cowgol/$program
        python3 "$COWGOL_SOURCE/scripts/compile.py" "$example/$program.cow" \
            --bootstrap-cc "$host_cc" --cc "$host_cc" --profile embedded-console \
            --ram-size 1024 --emit c -I "$lib/bindings/circuit" -I "$lib/bindings/cowgol/cgen" -o "$output.c"
        link_image "$output.c" "$output" -nostartfiles --specs=nano.specs --specs=nosys.specs
    done
fi

if [ -n "${ACK:-}" ]; then
    mkdir -p -- "$1/ack-basic" "$1/pascal"
    out=$(CDPATH= cd -- "$1" && pwd)
    ack=$(command -v "$ACK")
    ack_bin=$(dirname "$ack")
    ack_root=${ACKDIR:-$ack_bin/..}
    export ACKDIR="$ack_root"
    work=$(mktemp -d "$out/ack-build.XXXXXXXX")
    cd "$work"

    sed -e '/^#/d' -e '/^name cv/,$d' -e 's/0x10000100/0/g' \
        -e 's|{PLATFORMDIR}/boot.o|ack-boot.o|' \
        -e '/(\.bas:{TAIL}=/d' -e '/(\.p:{TAIL}=/d' \
        "$ack_root/share/ack/descr/rp2040" > microbit.descr
    sed -e 's/0x20001000/0x20020000/' -e 's/_stm32_startup/_microbit_startup/' \
        "$lib/examples/circuit/stm32f030/ack-boot.s" > ack-boot.s
    "$ack" -m./microbit.descr -c -o ack-boot.o ack-boot.s
    "$ack" -m./microbit.descr -c -o ack-provider.o "$example/ack-provider.s"
    "$ack" -m./microbit.descr -c -I"$lib/include" -o circuit-api.o "$lib/c/core/circuit_api.c"
    "$ack" -m./microbit.descr -c -I"$lib/include" -o circuit-basic.o "$lib/bindings/ack/circuit_basic.c"
    "$ack" -m./microbit.descr -c -DACK_BASIC -o basic-runtime.o "$example/ack-runtime.c"
    "$ack" -m./microbit.descr -c -o pascal-runtime.o "$example/ack-runtime.c"
    "${ARM_CC:-arm-none-eabi-gcc}" -std=c99 -mcpu=cortex-m4 -mthumb -Os \
        -ffreestanding -fno-builtin -ffunction-sections -fdata-sections -nostdlib -Wl,--gc-sections \
        -T "$example/ack-provider.ld" -I "$lib/include" \
        "$lib/c/ports/microbit-v2/gpio-circuit.c" "$lib/c/core/gpio.c" "$lib/c/core/l293d_circuit.c" \
        -lgcc -o provider.elf
    "${ARM_OBJCOPY:-arm-none-eabi-objcopy}" -O binary provider.elf provider.bin

    for program in button-led l293d; do
        "$ack" -m./microbit.descr -c.out -o ack-basic.out "$example/$program-ack.bas" \
            basic-runtime.o circuit-basic.o circuit-api.o ack-provider.o
        "$ack" -m./microbit.descr -c.out -o pascal.out "$example/$program.p" \
            pascal-runtime.o circuit-api.o ack-provider.o
        for language in ack-basic pascal; do
            "$ack_bin/aout2bin" -b 0 -r "$language.out" application.bin
            python3 - application.bin provider.bin "$out/$language/$program.bin" <<'PY'
from pathlib import Path
import sys

app, provider, output = (Path(arg) for arg in sys.argv[1:])
image = app.read_bytes()
if not 0 < len(image) <= 0x8000:
    raise SystemExit('ACK image exceeds the reserved flash region')
output.write_bytes(image.ljust(0x8000, b'\xff') + provider.read_bytes())
PY
            "${ARM_OBJCOPY:-arm-none-eabi-objcopy}" -I binary -O ihex \
                "$out/$language/$program.bin" "$out/$language/$program.hex"
        done
    done
fi
