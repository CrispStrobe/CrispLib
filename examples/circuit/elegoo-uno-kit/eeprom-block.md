# EEPROM blocks on the Uno R3 and classic Nano

Store a small settings record in the ATmega328P’s 1024-byte on-chip EEPROM.
Use the [C](../atmega328p/uno-kit-eeprom-block.c),
[CrispBASIC](../atmega328p/uno-kit-eeprom-block.bas), or
[ACK Pascal](../atmega328p/uno-kit-eeprom-block.p) example on a 16 MHz board.
The example needs no peripheral wiring. Reserve addresses 1020–1023 before
running it, since it writes its record there.

## Build and run

Set `CRISPBASIC` to the CrispBASIC CLI. For Pascal, set `ACK_AVR_OBJ` and
`ACK_AVR_SOURCE` to the matching AVR staging directory and source checkout.
Run the commands for your language from the CrispLib checkout.

```sh
tools/build-uno-kit-basic.sh examples/circuit/atmega328p/uno-kit-eeprom-block.bas out/eeprom-basic
tools/build-uno-kit-pascal.sh examples/circuit/atmega328p/uno-kit-eeprom-block.p out/eeprom-pascal eeprom
```

```sh
avr-gcc -mmcu=atmega328p -DF_CPU=16000000UL -DCRISP_UNO_KIT_CONSOLE_ONLY \
  -Os -ffunction-sections -fdata-sections -Wl,--gc-sections -Iinclude \
  examples/circuit/atmega328p/main.c examples/circuit/atmega328p/uno-kit-eeprom-block.c \
  c/ports/atmega328p/uno-kit-circuit.c c/ports/atmega328p/uno-kit-eeprom.c \
  c/core/i2c_gpio.c -o eeprom-block.elf
avr-objcopy -O ihex -R .eeprom eeprom-block.elf eeprom-block.hex
```

Open the serial monitor at 9600 baud after uploading. On erased EEPROM,
the first update changes three bytes of `[41, 255, 7, 126]` because the
second byte already contains `255`. The example reads all four bytes and
repeats the update, which reports zero changes. Resetting the board keeps
those bytes, so the first update on the next boot also reports zero changes.

## Read and update a record

In C, include `<crisp/uno_kit_eeprom.h>`. Pass an `unsigned char` buffer of at
least `count` bytes to `crisp_uno_eeprom_read_block(address, bytes, count,
&completed)` or `crisp_uno_eeprom_update_block(address, bytes, count,
&completed)`. Pass `NULL` for `&completed` if you do not need the prefix
length. C can operate on any range that fits in EEPROM and the caller’s buffer.

In ACK Pascal and CrispBASIC, the following calls stage up to 32 bytes.
Use the `Cl` prefix in Pascal and `FNCircuit` in CrispBASIC, for example
`ClUnoEepromBlockPut(0, 41)` and `FNCircuitUnoEepromBlockPut(0, 41)`.

| Call | Result |
| --- | --- |
| `UnoEepromBlockCapacity` | Capacity of the staging buffer in bytes. |
| `UnoEepromBlockPut(index, value)` | Stage a byte in 0–255 at a zero-based index. Returns `0` on success. |
| `UnoEepromBlockGet(index)` | Return the staged byte, or `-1` for an invalid index or unavailable byte. |
| `UnoEepromBlockRead(address, count)` | Replace staged data with the successfully read prefix. Returns `0` on success. |
| `UnoEepromBlockUpdate(address, count)` | Write bytes from staging indices `0` through `count - 1`. Returns the number of bytes changed on success. |
| `UnoEepromBlockProgress` | Successfully processed prefix length from the last read or update. Includes unchanged bytes during an update. |

Both APIs validate the whole EEPROM range before accessing it. The flat
update also checks that every requested byte is staged. A zero-byte call
accepts address 1024, reports zero progress, and preserves staged data.
An invalid call also preserves staged data. A nonempty read may replace the
staging data with an empty prefix if the first byte fails. In C, a failed
read leaves bytes beyond its successful prefix untouched.

A negative result indicates an invalid argument (`-1`), controller timeout
(`-2`), or write verification failure (`-3`). An update compares each byte
before programming and verifies each changed byte. During a failure, earlier
bytes can already be committed and the failing byte may have been programmed.
Keep EEPROM calls in foreground code. If a record must survive losing power
mid-update, use a record format that can detect an interrupted update.

[Native build setup](../../../docs/uno-kit-native.md) · [Firmware replay](../../../tests/replay-uno-kit-eeprom.mjs)
