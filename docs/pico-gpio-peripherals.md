# Native shift registers, keypad, display, and TMP36 on Pico

Open **Circuit → Examples**, search for **CrispLib Shift registers, display,
and analog input**, and choose **Pico** or **Pico 2** and a language.
Start the simulation and open the serial console. A successful run ends
with `BUS OK`. Pico loads a UF2. Pico 2 loads an ARM ELF in LabWired.

| Device | Pico wiring | API |
| --- | --- | --- |
| [74HC595](circuit-api/74hc595.md) | GP6 to SER, GP7 to SRCLK, GP8 to RCLK. /SRCLR high and /OE low. | Shift595Write |
| [74HC165](circuit-api/74hc165.md) | GP18 reads QH. GP7 drives CLK and GP10 drives /SH/LD. CLK INH and SER are low. A, C, F and H are high. | Shift165Read |
| [Seven-segment digit](circuit-api/seven-segment.md) | QA–QG feed A–G through individual 1 kΩ resistors. QH drives a separate indicator for bit 7. | Segment595Digit, Segment595Clear |
| [4×4 keypad](circuit-api/keypad-4x4.md) | GP2–GP5 are R0–R3. GP14–GP17 are C0–C3. A held key at R2/C1 reads 10. | Keypad4Scan |
| [TMP36](circuit-api/tmp36.md) | TMP36 OUT feeds MCP3008 CH0. GP13 clocks the bus, GP11 drives MOSI, GP9 selects the ADC, and GP12 reads MISO. | AdcSelect, Tmp36Millivolts |

All parts share the 3.3 V rail and ground. The Pico 2 fixture uses a
10 kΩ pull-up on each keypad column. Pass 3300 as the reference for
the authored fixture and the measured VREF in millivolts for a different
circuit. TMP36 readings of about 750 mV and 400 mV correspond to 25 °C and
−10 °C. Subtract 500 from the millivolt result to get tenths of a degree
Celsius. The 25 °C fixture is at a quantization boundary and accepts either
adjacent code. UART0 uses GP0 and GP1.

The program holds each LED pattern for 100 ms before changing it, scans the
keypad, and samples the ADC twice. The fixture starts with a key held and
the bench at 25 °C. The replay releases the key and changes the temperature
after the first sample. The firmware prints LIVE OK after observing both
changes.

## Build and replay

Set `PICO_SDK_PATH` and `PICOTOOL` to the Pico tool paths. Set `CRISPBASIC`,
`LOGOC`, and `COWGOL_SOURCE` to the language tools. Set `ACK` and `ACKDIR`
to the Pico-capable ACK installation.
[SDK 2.2.0](https://github.com/raspberrypi/pico-sdk/releases/tag/2.2.0) ·
[picotool 2.2.0](https://github.com/raspberrypi/picotool/releases/tag/2.2.0) ·
[ACK revision used for BASIC and Pascal](https://github.com/CrispStrobe/ack/tree/ccaf2df2982307aa965430d43a656c66b90bd75f)

For a fresh ACK checkout, the build below stages the Pico compiler and both
runtime libraries. Run it in the ACK checkout, then return to CrispLib.
The host compiler option in the example supports the assembler's common
symbols on newer GNU toolchains.

```sh
mkdir -p .obj/native/tmp
sed 's/^PLATS = all$/PLATS = em44 cpm rp2040/' Makefile > .obj/native/Makefile
TMPDIR="$PWD/.obj/native/tmp" make -f .obj/native/Makefile OBJ=.obj/native \
  PREFIX="$PWD/.obj/native/staging" LUA=lua AB_SANDBOX=no \
  'NINJA=ninja -j1' 'HOSTCC=gcc -fcommon' plat/rp2040/+all
export ACKDIR="$PWD/.obj/native/staging"
export ACK="$ACKDIR/bin/ack"
```

```sh
tools/build-pico-circuit.sh gpio-peripherals /tmp/crisplib-pico-gpio pico
tools/build-pico-circuit.sh gpio-peripherals /tmp/crisplib-pico2-gpio pico2
```

Sources for [ACK EM BASIC](../examples/circuit/pico-i2c/gpio-peripherals-ack.bas),
[CrispBASIC](../examples/circuit/pico-i2c/gpio-peripherals.bas),
[CrispLogo](../examples/circuit/pico-i2c/gpio-peripherals.lgo),
[Cowgol](../examples/circuit/pico-i2c/gpio-peripherals.cow), and
[ACK Pascal](../examples/circuit/pico-i2c/gpio-peripherals.p).

In the Code editor, **Export CrispLib firmware** offers a shift-register, keypad, and TMP36 recipe for each board. Build the archive and load its result
into the same circuit through **Load rebuilt CrispLib firmware**.
[Export and reimport guide](circuit-api/README.md#load-rebuilt-firmware-onto-your-circuit)

Run the command below from Brickwright. For each image the replay verifies
two identical cold boots with live input changes, the unchanged gallery
fixture, the MSB strap of the 74HC165 tied low, and MISO tied low at the
controller. It observes the shift order, latch state and LED currents,
keypad row release, and ADC voltages. The five languages
passed 25 wired cases on each board. Edited CrispBASIC builds were
reimported and replayed against the saved wiring.

```sh
for lang in ack-basic crispbasic logo cowgol pascal; do
  node scripts/verify-crisplib-gpio-peripherals.mjs pico \
    "/tmp/crisplib-pico-gpio/$lang.uf2"
  node scripts/verify-crisplib-gpio-peripherals.mjs pico2 \
    "/tmp/crisplib-pico2-gpio/$lang.elf"
done
```
