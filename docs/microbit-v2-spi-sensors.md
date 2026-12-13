# SPI and I²C peripherals on micro:bit V2

This example drives a MAX7219 LED matrix, reads an MCP3008 ADC, and uses
a BH1750 light sensor, an AS5600 angle sensor, and an SSD1306 OLED.
It runs native nRF52833 firmware in ACK EM BASIC, CrispBASIC, CrispLogo,
Cowgol, and ACK Pascal.

## Wire the circuit

| Signal | micro:bit edge pin | nRF52833 GPIO | Connection |
| --- | --- | --- | --- |
| I²C clock | P0 | P0.02 | SCL on the BH1750, AS5600, and SSD1306 |
| I²C data | P1 | P0.03 | SDA on the same three devices |
| SPI clock | P13 | P0.17 | MCP3008 CLK and the 74HCT245 input for the MAX7219 CLK |
| SPI data out | P15 | P0.13 | MCP3008 DIN and the 74HCT245 input for the MAX7219 DIN |
| SPI data in | P14 | P0.01 | MCP3008 DOUT |
| Matrix select | P12 | P0.12 | 74HCT245 input for the MAX7219 LOAD |
| ADC select | P16 | P1.02 | MCP3008 CS |

Use a shared ground and separate 3.3 V and 5 V rails. Power the
I²C devices and MCP3008 from 3.3 V and put a 4.7 kΩ pull-up on each
I²C line. Power the MAX7219 and 74HCT245 from 5 V. Enable the
74HCT245 in the direction from the micro:bit to the matrix. The MAX7219
requires a 3.5 V logic high at its inputs. Both chip-select inputs
idle high. The SPI mode is 0 and TIMER1 paces both buses. P12 is also
assigned to accessibility on the micro:bit edge connector, so this
fixture needs exclusive use of that pin.
[Micro:bit V2 pinout](https://tech.microbit.org/hardware/edge-connector/) ·
[MAX7219 datasheet](https://www.analog.com/en/products/MAX7219.html) ·
[MCP3008 datasheet](https://www.microchip.com/en-us/product/mcp3008)

## Use the device APIs

| Device | Example result |
| --- | --- |
| [MAX7219](circuit-api/max7219.md) | Draws an X on the eight matrix rows. |
| [MCP3008](circuit-api/mcp3008.md) | Reads single-ended and differential channels, including code 512 with half the reference voltage on channel 0. |
| [BH1750](circuit-api/bh1750.md) | Starts a conversion at address `0x5c` and reads 40,000 lx. |
| [AS5600](circuit-api/as5600.md) | Reads angle code 3072 and checks the magnet status and magnitude. |
| [SSD1306](circuit-api/ssd1306.md) | Writes a page pattern and a byte at the last display column. |

Each linked device page explains its functions, arguments, return values
and how to call them in all five languages. The [micro:bit source
directory](../examples/circuit/microbit-v2) contains the five complete
programs named `spi-sensors`. The program reports `BUS OK` after the checks.

## Build and replay

Set the compiler paths from the [micro:bit tool setup](microbit-v2-circuit.md#build-and-replay).
The build writes one `spi-sensors.hex` file per language.

```sh
tools/build-microbit-v2-circuit.sh /tmp/microbit-spi spi-sensors
```

With a Brickwright checkout that includes the circuit and its simulator
dependencies, replay the five images.

```sh
for language in ack-basic crispbasic logo cowgol pascal; do
  node scripts/verify-crisplib-spi-sensors-firmware.mjs \
    "/tmp/microbit-spi/$language/spi-sensors.hex" microbit-v2
done
```

The fault replay disconnects MISO, holds either I²C line low, and
releases each line in a separate run before the first I²C transaction.
The SDA case exposed a simulator defect. The fast clock path decoded the
BH1750 ACK while the electrical SDA voltage stayed stale. The supplier
fix settles the slower data net when the slave changes its drive.
All five native images reported `BUS OK` after SDA was released.
[Solver change and regression test](https://github.com/CrispStrobe/bw-board/commit/8318abe9663bd3fe2fafe81316e7f2903fd6a40b)

## Simulator qualification

All five native images passed 35 wired replay cases. The ten cold boots
each reported `BUS OK` and produced 24 MAX7219 frames, seven MCP3008
frames and 60 I²C frames. The longest simulated ADC conversion was
78.9 µs. Chromium also opened each Circuit card and its schematic, ran
its attached firmware, and verified the matrix and OLED state.

In Brickwright builds containing the gallery, search **Circuit →
Examples** for **CrispLib micro:bit V2 SPI and I²C peripherals**. After
selecting a language, switch to **Sim mode** and open the Controller
serial console. The gallery is on Brickwright GitHub `main`. The
SDA recovery fix is pinned there following successful supplier checks. Hosted publication is pending after the combined build failed its release checks.
[Brickwright gallery verification](https://github.com/CrispStrobe/brickwright/blob/15352de4/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#native-microbit-v2-spi-and-i²c-peripherals) ·
[Combined hosted build](https://github.com/CrispStrobe/brickwright/actions/runs/49027466263) ·
[SDA recovery supplier CI](https://github.com/CrispStrobe/bw-board/actions/runs/49034505654)
