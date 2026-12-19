# Native shift registers, keypad, display, and TMP36 on Uno and Nano

For examples with one device per circuit, see the [Uno and Nano device cards](avr-gpio-device-cards.md).

The same ATmega328P program image runs on the 16 MHz Uno R3 and classic Nano.
The five native Circuit examples run compiled firmware through the simulated
processor, GPIO registers, and peripheral wiring. Choose a language card for
**CrispLib Shift registers, display, and analog input**, then choose the Uno or Nano
wiring. The serial console shows BUS OK after the circuit completes its checks.

| Device | Native fixture pins | Named calls |
| --- | --- | --- |
| [74HC595](circuit-api/74hc595.md) | D6 to SER, D7 to SRCLK, D8 to RCLK. /SRCLR high and /OE low. | Shift595Write |
| [74HC165](circuit-api/74hc165.md) | A4 to QH, D7 to CLK, D10 to /SH/LD. CLK INH and SER low. A, C, F and H high. | Shift165Read |
| [Seven-segment digit](circuit-api/seven-segment.md) | QA–QG through individual 1 kΩ resistors to segments A–G. QH drives a separate indicator for bit 7. | Segment595Digit, Segment595Clear |
| [4×4 keypad](circuit-api/keypad-4x4.md) | R0–R3 to D2–D5. C0–C3 to A0–A3, logical pins 14–17. The initial R2/C1 closure returns 10. | Keypad4Scan |
| [TMP36](circuit-api/tmp36.md) | OUT to MCP3008 CH0. The converter uses D13/SCK, D11/MOSI, D9/CS, D12/MISO and a 5 V reference. | AdcSelect, Tmp36Millivolts |

Analog pin names use their Arduino logical numbers in the API. A4 is 18.
The input register shares a clock with the output register and captures fresh
parallel data on each read. The ADC reserves D9 and D11–D13 after selection
for the rest of the firmware run. UART0 uses D0 and D1. Timer 1 supplies the
delays for the fixture.

The held and released keypad states and 25 °C and −10 °C ADC points are used
by the replay. The delivered program accepts the initial fixture conditions
throughout a normal gallery run. The replay changes both inputs after the
first ADC transaction and verifies the additional LIVE OK serial receipt.
The conversion returns 747 mV or 400 mV for these two points with the fixture's
5 V reference. Subtract 500 for temperature in tenths of a degree Celsius.

## Build and replay

Use the [AVR tool setup](atmega328p-spi-sensors.md#build-and-replay), including
the qualified ACK EM22 compiler, Arduino AVR GCC, CrispBASIC CLI, compact Logo,
and Cowgol. The SDK build emits one Intel HEX per consumer.

```sh
tools/build-atmega328p-circuit.sh /tmp/crisplib-avr-gpio gpio-peripherals
ACK_AVR_OBJ=/path/to/ack/.obj ACK_AVR_SOURCE=/path/to/ack \
  tools/build-atmega328p-ack-circuit.sh gpio-peripherals /tmp/crisplib-avr-gpio
```

Sources for [ACK EM BASIC](../examples/circuit/atmega328p/gpio-peripherals-ack.bas),
[CrispBASIC](../examples/circuit/atmega328p/gpio-peripherals.bas),
[CrispLogo](../examples/circuit/atmega328p/gpio-peripherals.lgo),
[Cowgol](../examples/circuit/atmega328p/gpio-peripherals.cow), and
[ACK Pascal](../examples/circuit/atmega328p/gpio-peripherals.p).

In the Code editor, **Export CrispLib firmware** offers the shift register,
keypad, and TMP36 recipe for each board. Use the named calls from the
CrispBASIC source above. Build the archive and load its result into the same
circuit with **Load rebuilt CrispLib firmware**.
[Export and reimport instructions](circuit-api/README.md#load-rebuilt-firmware-onto-your-circuit)

The CLI replay boots each image twice with a keypad and temperature change,
once with the unchanged gallery initial state, and once with the high-order
74HC165 input strap grounded. All 40 runs passed. The assertions cover the physical shift order,
latch patterns, LED branch current, keypad row release, and temperatures
above and below zero. This qualification uses the instruction-level AVR
simulator. Hardware flashing and physical board measurements remain pending.
[CrispWright replay](https://github.com/CrispStrobe/crispwright/blob/main/scripts/verify-crisplib-avr-gpio-peripherals.mjs)

```sh
for board in uno nano; do
  for language in ack-basic crispbasic logo cowgol ack-pascal; do
    node scripts/verify-crisplib-avr-gpio-peripherals.mjs "$board" \
      "/tmp/crisplib-avr-gpio/$language.hex"
  done
done
```

Both exported CrispBASIC projects were also built, reimported, and replayed.
The conversion was checked against exact rounded arithmetic for all 1,024 ADC
codes and all accepted reference voltages in whole millivolts.
