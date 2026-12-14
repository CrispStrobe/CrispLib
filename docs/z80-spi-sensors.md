# Z80 / CP/M SPI and I²C peripherals

ACK EM BASIC, CrispBASIC, CrispLogo, Cowgol, and ACK Pascal have native CP/M
examples for MAX7219, MCP3008, BH1750, AS5600, and SSD1306. All five execute
8080-compatible machine code on the 7.3728 MHz Z80 in the wired simulator.

## Run in Brickwright

Open **Circuit → Examples**, search for **CrispLib SPI and I²C peripherals**,
choose **Z80** and a language, then select **Sim mode** (▶). The gallery loads the matching
CP/M program into the debugger and runs it against the displayed address
decode, I/O latch, buffer, and peripherals. Switch back to **Build mode**
to stop. The matrix and OLED show the two test
patterns. The serial console reports `BUS OK` after the sensor checks pass.

## Port and power wiring

| Port | Bit | Connection |
| --- | --- | --- |
| `$40` write | 0 | 74HC374 Q0 to SPI SCK |
| `$40` write | 1 | Q1 to SPI MOSI |
| `$40` write | 2 | Q2 to MAX7219 CS, active low |
| `$40` write | 3 | Q3 to MCP3008 CS, active low |
| `$40` write | 4–5 | Q4/Q5 drive 2N7002 gates. Drains sink SDA/SCL and sources go to ground. Pull SDA and SCL up to 3.3 V. |
| `$41` read | 0–2 | 74HCT244 inputs sample SDA, SCL, and MCP3008 MISO respectively. |

The SPI devices and the latch use the 5 V rail. The I²C devices use the
3.3 V rail and share ground with the SPI devices. The simulator fixture
uses the 74HC244 model for the HCT input buffer wiring. Consult the part
specifications for physical input thresholds and startup state.
[74HC374](https://www.ti.com/product/SN74HC374) ·
[2N7002](https://assets.nexperia.com/documents/data-sheet/2N7002.pdf)

The [standalone Z80 device cards](z80-spi-device-cards.md) each use a
separate circuit and show the named library calls in all five languages.

Applications use the existing Circuit service numbers and the fixture's
logical IDs. Use `8,9,10,127` for the MAX7219 and `8,9,11,12` for the ADC
(clock, MOSI, CS, MISO respectively), and `14,15` for I²C SCL/SDA. The
SSD1306 service packs those pins as `14*128+15`. The incrementing I²C
poll counter bounds failed line recovery on this clock. Sensor delays use
an independent calibrated millisecond loop.
[Service operations](circuit-api-examples.md) ·
[C and assembly port](../c/ports/z80-latch) ·
[Five language sources](../examples/circuit/z80-spi)

## Build and replay

Set `ACK` to a CP/M-capable native ACK executable, `CRISPBASIC` to the compiler
CLI, `LOGOC` to the Circuit-enabled compact Logo compiler, and `COWGOL_SOURCE`
to the Cowgol checkout with its EM22 C-bootstrap tools built. The generated
CrispBASIC and CrispLogo programs use a dedicated 4 KiB stack through the
example entry point. The stock 512-byte ACK CP/M stack overflowed into static
data during the mixed-bus workload. From CrispLib run

```sh
tools/build-z80-spi-sensors.sh /tmp/crisplib-z80-spi-build
```

From Brickwright with the pinned bw-board and bw-circuit-ui installed run

```sh
for consumer in ack-basic crispbasic logo cowgol pascal; do
  node scripts/verify-crisplib-spi-sensors-firmware.mjs \
    "/tmp/crisplib-z80-spi-build/$consumer.com" z80
done
```

Each binary must print `BUS OK` on two cold boots. The replay compares 24
matrix frames and all eight final rows, seven ADC frames with fixed
voltages, the BH1750 conversion interval, AS5600 repeated starts and
register reads, and SSD1306 panel state and image bytes. Removing MISO
must make the program reject the first ADC measurement.
[Wired fixture](https://github.com/CrispStrobe/brickwright/blob/main/overlay/scratch-gui/native-examples/crisplib-z80-spi-sensors/circuit.json)
