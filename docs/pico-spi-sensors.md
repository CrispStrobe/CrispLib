# Native Pico SPI and I²C sensors

The example uses a single Raspberry Pi Pico to drive a MAX7219 LED
matrix, read an MCP3008 ADC, and operate BH1750, AS5600, and SSD1306
devices. The same five language sources build as UF2 for Pico and as ELF
and UF2 for Pico 2. Qualification covers Brickwright’s wired simulators.

## Wired circuit

Open **Circuit → Examples**, choose **CrispLib SPI and I²C peripherals**,
and select **Pico 2** and a language. Start the simulation and open the
serial console. To open the original Pico schematic separately, download
its circuit JSON. [Editable Pico circuit](https://raw.githubusercontent.com/CrispStrobe/brickwright/main/overlay/scratch-gui/static/code-examples/crisplib-pico-spi-sensors-bench.json)

| Pico signal | Connection |
| --- | --- |
| GP5 SCL, GP4 SDA | BH1750, AS5600, and SSD1306. Fit a separate 4.7 kΩ pull-up to 3.3 V on each line. |
| GP18 clock, GP19 MOSI | MCP3008 CLK and DIN at 3.3 V. Branch through 74HCT245 A0 and A1 to MAX7219 CLK and DIN at 5 V. |
| GP17 matrix select | Route through 74HCT245 A2 to MAX7219 LOAD. Fit a 10 kΩ pull-up to 3.3 V on the Pico side. |
| GP20 ADC select | MCP3008 CS, with a 10 kΩ pull-up to 3.3 V. |
| GP16 MISO | MCP3008 DOUT. MAX7219 DOUT is left open. |
| Supply and ground | Common ground. Pico GPIO logic, MCP3008 VDD and VREF, and the I²C devices use 3.3 V. The MAX7219 and 74HCT245 use 5 V. Tie 74HCT245 DIR high and OE low for A-to-B drive. |

The MAX7219 specifies a 3.5 V minimum input high. The circuit uses
the HCT part’s TTL-level inputs for the 3.3 V to 5 V interface.
[MAX7219 datasheet](https://www.analog.com/media/en/technical-documentation/data-sheets/MAX7219-MAX7221.pdf) ·
[74HCT245 datasheet](https://assets.nexperia.com/documents/data-sheet/74HC_HCT245.pdf)

The BH1750 ADDR strap is high (`0x5c`). The AS5600 uses `0x36` with
DIR low. The SSD1306 uses `0x3c` in 128×64 page mode. The MCP3008 bench
uses inputs at zero, half scale, three-quarter scale, and full scale.
[MCP3008 datasheet](https://ww1.microchip.com/downloads/aemDocuments/documents/MSLD/ProductDocuments/DataSheets/MCP3004-MCP3008-Data-Sheet-DS20001295.pdf) ·
[I²C device datasheets](circuit-peripherals.md)

## Build and run

Set up the [Pico SDK and compilers](pico-gpio-peripherals.md#build-and-replay).
The table links the full programs and the device references describe the
named functions for each device.

```sh
tools/build-pico-circuit.sh spi-sensors /tmp/pico-spi pico
tools/build-pico-circuit.sh spi-sensors /tmp/pico2-spi pico2
```

| Consumer | Source |
| --- | --- |
| ACK EM BASIC | [spi-sensors-ack.bas](../examples/circuit/pico-i2c/spi-sensors-ack.bas) |
| CrispBASIC | [spi-sensors.bas](../examples/circuit/pico-i2c/spi-sensors.bas) |
| CrispLogo | [spi-sensors.lgo](../examples/circuit/pico-i2c/spi-sensors.lgo) |
| Cowgol | [spi-sensors.cow](../examples/circuit/pico-i2c/spi-sensors.cow) |
| ACK Pascal | [spi-sensors.p](../examples/circuit/pico-i2c/spi-sensors.p) |

Run the verifier from Brickwright. To edit CrispBASIC and rebuild, choose
the matching Pico 2 SPI and I²C profile in **Export CrispLib firmware
project…**. [ZIP workflow](circuit-api/README.md#load-rebuilt-firmware-onto-your-circuit)

```sh
node scripts/verify-crisplib-spi-sensors-firmware.mjs /tmp/pico-spi/crispbasic.uf2
node scripts/verify-crisplib-spi-sensors-firmware.mjs /tmp/pico2-spi/crispbasic.elf pico2
```

The replay checks MAX7219 configuration and every row, MCP3008
single-ended and pseudo-differential values, raw BH1750 counts and the
180 ms conversion wait, all five AS5600 selectors, and SSD1306 page bytes
at the right edge and last address. It checks SPI select and clock
timing, I²C repeated START and ACK/NACK, and a disconnected MISO replay
in which the ADC still transmits 512 and the example rejects the
value received at the Pico.
[Replay evidence and UF2 hashes](https://github.com/CrispStrobe/brickwright/blob/main/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#native-pico-spi-and-sensor-firmware)

## Calling the provider

Initialize the Pico bus once as shown in the build guide. Pass service
numbers and four compact operands in the language-specific binding.
Fill unused operands with zero. Each row gives the operation and an
example with the fixture values. [Binding syntax](pico-i2c.md#calling-the-provider)

| Service | Operation and result | Example call operands |
| --- | --- | --- |
| 22 | Bind SPI mode 0 using SCK, MOSI, active-low CS, and MISO. Use 127 for transmit-only. Returns 0 on success. | `22,18,19,17,127` for the matrix or `22,18,19,20,16` for the ADC |
| 23 | Initialize MAX7219 in raw eight-row mode at intensity 0–15. Returns 0 on success. | `23,7,0,0,0` |
| 24 | Write one MAX7219 register. Registers 1–8 take row bytes, 9 sets decode mode, 10 sets intensity, 11 sets scan limit, 12 sets shutdown/normal, and 15 sets display test. Returns 0 on success. | `24,1,129,0,0` |
| 25 | Read ADC channel 0–7 in single-ended mode (1) or pseudo-differential mode (0). Returns a raw code from 0 to 1023. | `25,0,1,0,0` returns 512 |
| 26 | Start BH1750 continuous high-resolution mode and wait 180 ms at the default MTreg. Returns 0 on success. | `26,5,4,92,0` |
| 27 | Read and cache the BH1750 whole-lux measurement. A failed transfer invalidates the cached result. Returns 0 on success. | `27,5,4,92,0` |
| 28 | Read byte 0 (low) or byte 1 (high) of the last successful light sample. Combine as `lo + 256 * hi` in a wide integer. | `28,0,0,0,0` returns 64 and `28,1,0,0,0` returns 156 |
| 29 | Read AS5600 selector 0 raw angle, 1 filtered angle, 2 magnet status, 3 AGC, or 4 magnitude. Both angle values have 4096 counts per turn. | `29,5,4,0,0` returns 3072 for 270° |
| 30 | Initialize SSD1306 page mode at address 60 or 61. Returns 0 on success. | `30,5,4,60,0` |
| 31 | Write one vertical pixel byte. Encode the bus as `SCL*128+SDA` and the position as `page*128+column`. Bit zero is at the top. Returns 0 on success. | `31,644,60,1023,165` writes page 7, column 127 |

Invalid arguments return −1. I²C uses −2 for a line held low and −3
for an address or byte NACK. SPI has no peripheral acknowledgement.
The examples compare the returned ADC code to a known input, which
is how they detect the missing MISO connection.

For native C, `crisp_rp2040_spi_bind` sets the selected pin map and
fills the `crisp_spi_bus` transfer callback. Call it after starting
the RP2040 microsecond timer. The caller owns the pin map for the
lifetime of the bus. The callback clocks MSB first, keeps CS low across
the entire 1–255 byte transfer, and samples MISO on high clock. Pass
a null input pointer for a transmit-only transfer. Keep unselected
devices’ CS lines high when sharing MOSI and SCK. The example uses
service 22 to choose each device before calling its driver. SPI and
I²C pins stay disjoint.

[RP2040 SPI API](../include/crisp/rp2040_spi.h) ·
[GPIO SPI implementation](../c/ports/rp2040/spi_gpio.c) ·
[MAX7219 and MCP3008 C APIs](../include/crisp/spi_peripherals.h) ·
[BH1750, AS5600, and SSD1306 C APIs](../include/crisp/circuit_devices.h) ·
[Compact service implementation](../c/ports/rp2040/i2c_circuit.c)
