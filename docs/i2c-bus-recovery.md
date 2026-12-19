# I²C bus recovery with PCF8574

In CrispWright, open **Circuit → Examples → CrispLib I²C bus recovery**.
Choose your chip and one of the five CrispLib languages. The lesson has
native firmware and a wired schematic for Uno, classic Nano, Pico,
Pico 2, micro:bit V2, STM32F030, STM32G030, STC89C52RC, the 65C02
breadboard, and Z80/CP/M.

## Reproduce the fault and recover

The switches named **Hold SCL** and **Hold SDA** connect one bus line
to ground. Keep one switch open while you test the other. The
pull-ups and the PCF8574 stay connected.

| Board | SCL | SDA |
| --- | --- | --- |
| Uno and classic Nano | A5 | A4 |
| Pico and Pico 2 | GP5 | GP4 |
| micro:bit V2 | P0 | P1 |
| STM32F030 and STM32G030 | PA0 | PA1 |
| STC89C52RC | P1.6 | P1.7 |
| 65C02 breadboard | W65C22 PB6 | W65C22 PB7 |
| Z80/CP/M | Buffer 1A1 | Buffer 1A0 |

1. Open both switches and start the simulator. The expander LED lights
   and the serial console reports `I2C OK` or `BUS OK`.
2. Stop the simulator, close **Hold SCL**, and start it again. The
   clock line stays near 0 V and the console reports an error.
3. Stop, open **Hold SCL**, and start again. The PCF8574 accepts the
   write and the LED lights. A failed transfer ends the example program,
   so begin a fresh run after releasing the line.
4. Repeat with **Hold SDA**. A low SDA while the controller is idle
   prevents a valid START condition.

Use the voltage overlay to see which line is held low. The switch is
on the expander side of the bus. The board-specific schematics keep the
pull-ups and level shifter used by the original PCF8574 example.

## Run or edit from Code

Choose **CrispLib I²C bus recovery** in the Code examples library
and select **Run in Circuit**. The editable program calls
`Pcf8574Write` at I²C address `0x20` with the byte `251` (`0xFB`).
This clears P2 and lights the active-low LED. The program prints
`0` for success and a negative status if a line is held. Run it again
after opening the switch. [PCF8574 signatures, return values, and five language examples](circuit-api/pcf8574.md)

## Repeat the wired checks

From the CrispWright checkout that contains the lesson, run the replay
on a chip and language. The script loads the circuit and firmware paths
from the same catalogue used by the picker.

```sh
node scripts/verify-crisplib-i2c-recovery.mjs arduino-uno crispbasic
node scripts/verify-crisplib-i2c-recovery.mjs stc89c52rc pascal
```

The simulator replays four cases for each of the 50 choices. Each held
line prevents a successful transfer. A fresh run after release
verifies the address, data and acknowledgments, the expected readback,
the idle voltages, and the LED current. These are simulator results.
