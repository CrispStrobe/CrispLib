# MAX7219 matrix chain on Uno R3 and classic Nano

Drive one to eight 8×8 MAX7219 matrix modules from a 16 MHz ATmega328P.
The two-device example writes different patterns to each module, changes
brightness and sleep on the second module, and clears the first independently.
Use two modules, or a board with two MAX7219 chips in a daisy chain, to run it
as written.

## Wiring

| Uno R3 or classic Nano | First MAX7219 module |
| --- | --- |
| D11 (MOSI) | DIN on the input side |
| D13 (SCK) | CLK |
| D10 (SS) | LOAD, sometimes marked CS |
| GND | GND |
| Regulated 5 V | VCC |

Connect the first module’s DOUT to the second module’s DIN. Connect CLK,
LOAD, 5 V and GND to both modules. Continue from each DOUT to the next DIN.
For multiple modules, use a regulated 5 V supply sized for the chain and
connect its ground to the Arduino GND. D12 has no wire from the display.
The module wired directly to D11 is device `0`; the next is device `1`.
[Analog Devices MAX7219/MAX7221 datasheet](https://www.analog.com/media/en/technical-documentation/data-sheets/MAX7219-MAX7221.pdf#page=11)

## Build and run

The example is available in [C](../atmega328p/uno-kit-max7219-chain.c),
[CrispBASIC](../atmega328p/uno-kit-max7219-chain.bas),
[ACK Pascal](../atmega328p/uno-kit-max7219-chain.p), and
[CrispLogo](../atmega328p/uno-kit-max7219-chain.lgo). The
[ACK EM BASIC](../atmega328p/uno-kit-max7219-chain-ack.bas) and
[Cowgol](../atmega328p/uno-kit-max7219-chain.cow) examples use the same
`max7219` profile and wiring.
Set `CRISPBASIC` or `LOGOC` to the corresponding compiler. Set `ACK_AVR_OBJ`
and `ACK_AVR_SOURCE` for an ACK C or Pascal build.

```sh
tools/build-uno-kit-basic.sh examples/circuit/atmega328p/uno-kit-max7219-chain.bas out/max7219-basic
tools/build-uno-kit-ack.sh examples/circuit/atmega328p/uno-kit-max7219-chain.p out/max7219-pascal max7219
tools/build-uno-kit-ack.sh examples/circuit/atmega328p/uno-kit-max7219-chain.c out/max7219-ack-c max7219
tools/build-uno-kit-logo.sh examples/circuit/atmega328p/uno-kit-max7219-chain.lgo out/max7219-logo max7219
```

To build the C example with AVR GCC, rename the example entry point when
compiling it and link it with the native kit startup.

```sh
mkdir -p out/max7219-c
program=examples/circuit/atmega328p/uno-kit-max7219-chain.c
avr-gcc -mmcu=atmega328p -DF_CPU=16000000UL -Dmain=crisp_avr_program \
  -Os -ffunction-sections -fdata-sections -Iinclude -c "$program" -o out/max7219-c/demo.o
avr-gcc -mmcu=atmega328p -DF_CPU=16000000UL -DCRISP_UNO_KIT_CONSOLE_ONLY \
  -Os -ffunction-sections -fdata-sections -Wl,--gc-sections -Iinclude \
  out/max7219-c/demo.o examples/circuit/atmega328p/main.c \
  c/ports/atmega328p/uno-kit-circuit.c c/ports/atmega328p/uno-kit-max7219.c \
  c/core/i2c_gpio.c c/core/spi_peripherals.c -o out/max7219-c/demo.elf
avr-objcopy -O ihex -R .eeprom out/max7219-c/demo.elf out/max7219-c/demo.hex
```

Upload the HEX file and open the serial monitor at 9600 baud. The first
lines include deliberate invalid requests returning `-1`. The valid draw
operations return `0` and the last line reports two configured devices.
At the end, device `0` has one pixel lit in its last logical row. Device
`1` has two pixels lit in its first row and one in its last row.

## Device operations

Use `clmax7219...` in C, `ClMax7219...` in Pascal and `FNCircuitMax7219...`
in CrispBASIC. CrispLogo uses the same arguments through `clcircuit` with
the service numbers below, followed by zeroes for unused arguments. For
example, `clmax7219row(1, 0, 128)` or `clcircuit 115 1 0 128 0` sets the
highest bit of the second display’s first row.

| Operation | Logo service | Result |
| --- | --- | --- |
| `Begin(devices, intensity)` | 110 | Configure and clear 1–8 connected devices. Brightness is 0–15. |
| `Devices` | 111 | Return the configured device count, or `0` before setup or after an SPI timeout. |
| `Brightness(device, intensity)` | 112 | Change one device’s brightness to 0–15. |
| `Sleep(device, enabled)` | 113 | Use `1` to blank one device while preserving its pixel data or `0` to wake it. |
| `Clear(device)` | 114 | Clear all eight rows on one device. |
| `Row(device, index, pattern)` | 115 | Replace an entire row. Index is 0–7 and pattern is 0–255. |
| `Column(device, index, pattern)` | 116 | Replace an entire column, leaving the other columns intact. Index is 0–7 and pattern is 0–255. |
| `Pixel(device, y, x, on)` | 117 | Turn one pixel on (`1`) or off (`0`). Both coordinates are 0–7. |

Bit 7 of a row pattern corresponds to logical column 0. Bit 7 of a column
pattern corresponds to logical row 0. The physical direction depends on the
module’s LED wiring and orientation. Commands return `0` on success, `-1`
for an invalid argument or before successful setup, and `-2` if SPI stalls.
After a timeout, call `Begin` again and redraw. SPI output confirms bytes
left the MCU. Detection of attached modules requires observing the display.

Portable C applications with their own SPI transport can include
`<crisp/spi_peripherals.h>` and use `crisp_max7219_chain_init` and
`crisp_max7219_chain_write`. The transport holds LOAD low for all bytes in
one transfer. Use `CRISP_MAX7219_CHAIN_ALL` to write the same register on
every device in one transfer. For a register write to one device, the core
sends a NO-OP word for each other device, with the farthest device first.

[Native build setup](../../../docs/uno-kit-native.md) · [AVR8js replay](../../../tests/replay-uno-kit-max7219-chain.mjs)
