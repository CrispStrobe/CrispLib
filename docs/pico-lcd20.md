# Native Pico 20×4 character LCD

In Brickwright, open **Circuit → Examples** and search for **Pico 20×4 LCD
text**. Choose a language and switch to **Sim**. The first three rows
show `CRISPLIB`, `  READY`, and `ROW-THREE`. The last row places
`EDGE!` in the rightmost five cells.

## Wiring

Use GP5 for SCL and GP4 for SDA on the 3.3 V side of a bidirectional I²C
level shifter. Put the PCF8574 backpack at address `0x27` on the 5 V
side, with a common ground. The LCD uses the usual P0=RS, P1=R/W,
P2=E, P3=backlight, and P4–P7=D4–D7 mapping. Set the contrast voltage
for the module and size the display supply and backlight for its ratings.
The simulator uses a separate backlight resistor.

## Build and replay

Use the [Pico toolchain setup](pico-i2c.md#build-with-pico-sdk), then
build the five native Pico UF2 files:

```sh
tools/build-pico-circuit.sh lcd20 /tmp/pico-lcd20
```

The Pico SDK initializes the bus at startup for CrispBASIC, CrispLogo,
and Cowgol. ACK EM BASIC and ACK Pascal initialize it through the bare
RP2040 provider before calling Begin. The packed bus is
`5 × 128 + 4 = 644`, geometry 1 selects 20×4, and the samples use a
backlight bit of 1. The native Pico SDK example can direct its standard
output to the LCD with the compact console selector. It restores UART0
before reporting status, including after a display write error.

| Language | Complete firmware source |
| --- | --- |
| ACK EM BASIC | [lcd20-ack.bas](../examples/circuit/pico-i2c/lcd20-ack.bas) |
| CrispBASIC | [lcd20.bas](../examples/circuit/pico-i2c/lcd20.bas) |
| CrispLogo | [lcd20.lgo](../examples/circuit/pico-i2c/lcd20.lgo) |
| Cowgol | [lcd20.cow](../examples/circuit/pico-i2c/lcd20.cow) |
| ACK Pascal | [lcd20.p](../examples/circuit/pico-i2c/lcd20.p) |

Use the [HD44780 device reference](circuit-api/hd44780.md) for the function
definitions, arguments, and examples by language.

From Brickwright, run
`node scripts/verify-crisplib-lcd20-firmware.mjs /tmp/pico-lcd20/cowgol.uf2 pico`.
The replay checks two cold boots, the four LCD addresses, and the text
written to the PCF8574 backpack. It also checks the bus and serial result
after an injected NACK on the first character. Physical hardware
qualification is pending.
