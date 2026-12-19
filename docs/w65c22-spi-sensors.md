# MAX7219, MCP3008, BH1750, AS5600, and SSD1306 on the 65C02

See the [combined workbenches guide](w65c22-i2c-workbenches.md) for the
editable CrispBASIC recipe and the Circuit Editor chip picker.

The five examples share a 1 MHz W65C22. The MAX7219 LED matrix and
MCP3008 ADC use SPI mode 0. The BH1750 light sensor, AS5600 magnetic
angle sensor, and SSD1306 display use I²C. The examples build to ROM
images for both the Eater and G-Pascal memory maps. Qualification uses
CrispWright's wired simulator. Physical-board testing is deferred.

## Open and wire the circuit

In CrispWright's Circuits editor, open **Examples** and search for
**CrispLib SPI and I²C peripherals**. Choose **6502 Breadboard** and a language.
Run it to draw the LED matrix pattern and write the OLED pixels.
The gallery board mirrors the VIA across `$6000–$7FFF`, so both ROM
maps reach the same peripheral. The ACK examples report through PA1,
which the CLI replay decodes. The editable **Run in Circuit** examples
in the Code editor use the Uno host bridge for these devices.
[Gallery circuit and ROMs](https://github.com/CrispStrobe/crispwright/tree/main/overlay/scratch-gui/native-examples/crisplib-via-spi-sensors) ·
[Code editor and target coverage](circuit-platforms.md)

| VIA signal | CrispLib pin | Connection |
| --- | ---: | --- |
| PB0 SCK | 8 | MCP3008 CLK and 74HCT245 A0 to MAX7219 CLK |
| PB1 MOSI | 9 | MCP3008 DIN and 74HCT245 A1 to MAX7219 DIN |
| PB2 matrix select | 10 | 74HCT245 A2 to MAX7219 LOAD |
| PB3 ADC select | 11 | MCP3008 CS |
| PB4 MISO | 12 | MCP3008 DOUT. Leave MAX7219 DOUT open. |
| PB6 SCL, PB7 SDA | 14, 15 | Connect to all three I²C devices. Fit a separate 4.7 kΩ pull-up to 3.3 V per line. |

Fit 10 kΩ pull-ups to 3.3 V on both selects. The VIA, MCP3008
VDD and VREF, and the I²C devices use 3.3 V. The MAX7219 and
74HCT245 use 5 V and a common ground with the rest of the circuit.
Tie the translator's DIR high and OE low. For a 5 V VIA installation,
use voltage-compatible interfaces to the 3.3 V peripherals.
Set the BH1750 ADDR strap high for `0x5c`, AS5600 DIR low for the
fixture orientation, and the SSD1306 address to `0x3c`.
[W65C22 datasheet](https://www.wdc65xx.com/wdc/documentation/w65c22.pdf) ·
[MAX7219 datasheet](https://www.analog.com/media/en/technical-documentation/data-sheets/MAX7219-MAX7221.pdf) ·
[MCP3008 datasheet](https://ww1.microchip.com/downloads/aemDocuments/documents/MSLD/ProductDocuments/DataSheets/MCP3004-MCP3008-Data-Sheet-DS20001295.pdf) ·
[I²C device datasheets](circuit-peripherals.md)

The [standalone W65C22 device cards](w65c22-spi-device-cards.md) each use a
separate circuit and teach the named library calls in all five languages.

## Use the five language bindings

Each example initializes the provider once, draws eight matrix rows,
compares seven ADC readings, reads light and angle, and paints specific
OLED columns. Successful programs print `BUS OK` or `I2C OK` on
the target's serial console.

| Consumer | Source and example call | ROM map |
| --- | --- | --- |
| ACK EM BASIC | [Example](../examples/circuit/via-i2c/spi-sensors-ack.bas). Run `CALL clbviai2cinit(R%)` once. Set `OP%=25:A%=0:B%=1:C%=0:D%=0` and call `clbcircuit(OP%,A%,B%,C%,D%,R%)`. | G-Pascal VIA `$7FF0` |
| CrispBASIC | [Example](../examples/circuit/via-i2c/spi-sensors.bas). The startup wrapper initializes the provider. Read channel zero with `FNclcircuit(25,0,1,0,0)`. | Eater VIA `$6000` |
| CrispLogo | [Example](../examples/circuit/via-i2c/spi-sensors.lgo). The startup wrapper initializes the provider. Use `(clcircuit 25 0 1 0 0)`. | Eater VIA `$6000` |
| Cowgol | [Example](../examples/circuit/via-i2c/spi-sensors.cow). Include `circuit.coh` and use `ClCircuit(25,0,1,0,0)`. The startup wrapper initializes the provider. | Eater VIA `$6000` |
| ACK Pascal | [Example](../examples/circuit/via-i2c/spi-sensors.p). Declare the external functions, call `crisp_w65c22_i2c_circuit_init`, and use `clcircuit(25,0,1,0,0)`. | G-Pascal VIA `$7FF0` |

Bind the ADC with service 22 before calling service 25. Service
calls take four operands after the service number. Fill unused
operands with zero.

| Service | Operation and result | Operands with fixture values |
| --- | --- | --- |
| 4 | Wait 0–32767 ms using W65C22 Timer 2. | `100,0,0,0` waits 100 ms. |
| 22 | Bind SPI mode 0 with clock, MOSI, CS, and MISO. Use 127 for transmit-only. | `8,9,10,127` selects MAX7219. `8,9,11,12` selects MCP3008. |
| 23 | Initialize MAX7219 in raw eight-row mode at intensity 0–15. | `7,0,0,0` |
| 24 | Write one MAX7219 register. Registers 1–8 take row bytes, 9 sets decode mode, 10 sets intensity, 11 sets scan limit, 12 sets shutdown/normal, and 15 sets display test. | `1,129,0,0` sets the outside pixels of the first row. |
| 25 | Read ADC channel 0–7 in single-ended mode (1) or pseudo-differential mode (0). Returns a raw code from 0 to 1023. | `0,1,0,0` returns 512. |
| 26 | Start BH1750 continuous high-resolution mode and wait 180 ms at the default MTreg. Clears the cached reading. | `14,15,92,0` |
| 27 | Read and cache the BH1750 whole-lux measurement. A failed transfer invalidates the cached result. | `14,15,92,0` |
| 28 | Read byte 0 (low) or byte 1 (high) of the last successful light sample. Combine as `lo + 256 * hi` in a wide integer. | `0,0,0,0` returns 64. `1,0,0,0` returns 156. |
| 29 | Read AS5600 selector 0 raw angle, 1 filtered angle, 2 magnet status, 3 AGC, or 4 magnitude. Both angles have 4096 counts per turn. | `14,15,0,0` returns 3072 for 270°. |
| 30 | Initialize SSD1306 page mode at address 60 or 61. | `14,15,60,0` |
| 31 | Write one vertical pixel byte. Encode the bus as `SCL*128+SDA` and the position as `page*128+column`. Bit zero is at the top. | `1807,60,1023,165` writes page 7, column 127. |

Actions return 0 on success. Invalid arguments return −1. I²C
returns −2 on a held line or −3 on a NACK. SPI has no peripheral
acknowledgment. The ADC example detects a disconnected data return
by comparing its first reading to a known half-scale input.

For native C, `crisp_w65c22_spi_bind(bus, select, miso)` fills a
`crisp_spi_bus`. Its callback transfers 1–255 bytes MSB first, with
chip select active for the whole frame. A null receive pointer permits
transmit-only operation. The frame masks IRQs and restores the
entry interrupt state when complete. Use the provider from foreground
code. Initialize the combined I²C port first and compile the I²C
transfer routine with `CRISP_VIA_SPI` so it preserves the SPI direction
bits. The included build recipe sets both options.
[SPI API](../include/crisp/w65c22_spi.h) ·
[SPI C and 65xx implementation](../c/ports/w65c22/spi.c) ·
[SPI transfer loop](../c/ports/w65c22/spi-transfer.S) ·
[Circuit provider](../c/ports/w65c22/spi-sensor-circuit.c) ·
[MAX7219 and MCP3008 APIs](../include/crisp/spi_peripherals.h) ·
[BH1750, AS5600, and SSD1306 APIs](../include/crisp/circuit_devices.h)

## Build and replay

Set the compilers and paths as described in the W65C22 build guide.
Build from the CrispLib checkout. [W65C22 compiler setup](w65c22-i2c.md#build-and-replay)

```sh
tools/build-w65c22-i2c-examples.sh /tmp/crisplib-via-spi-roms spi-sensors
```

From CrispWright with its pinned packages installed, run the wired
simulator for all five images.

```sh
for rom in crispbasic logo cowgol; do
  node scripts/verify-crisplib-spi-sensors-firmware.mjs "/tmp/crisplib-via-spi-roms/$rom.rom" eater
done
for rom in ack-basic pascal; do
  node scripts/verify-crisplib-spi-sensors-firmware.mjs "/tmp/crisplib-via-spi-roms/$rom.rom" gpascal
done
```

The replay checks two cold boots and a disconnected MISO run per ROM.
It checks the SPI transfer bytes and select timing, the MCP3008
conversion time against the 1.2 ms limit, the I²C responses and NACKs,
the OLED framebuffer, and the final idle state of both buses.
Append `--gallery` to replay the same image on the circuit extracted
from the Circuits editor example.
[CrispWright verification and ROM hashes](https://github.com/CrispStrobe/crispwright/blob/main/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#native-65c02-spi-and-i%C2%B2c-peripherals)
