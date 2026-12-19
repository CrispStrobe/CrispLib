# STM32F030 SPI and I²C peripherals

Open **Circuit → Examples** in CrispWright and search for **CrispLib SPI
and I²C peripherals**. Choose **STM32F030** and a language, then switch
to **Sim mode**. Each example boots a native Cortex-M0 flash image. The
matrix draws an X, the SSD1306 shows a pixel pattern, and USART1 reports
`BUS OK` or `BUS-OK` when all five devices pass. The qualification uses the
wired simulator on the STM32F030F4 profile.

## Wiring

The [STM32F030 port](../c/ports/stm32f030/spi-sensor-circuit.c)
uses the reset 8 MHz HSI clock and TIM14 at 1 MHz. PA0 and PA1 drive low or
release to input mode for Standard-mode I²C.

| Pin | Connection |
| --- | --- |
| PA0 (0), PA1 (1) | I²C SCL and SDA. Use one 4.7 kΩ pull-up per line to 3.3 V. BH1750 at `0x5C`, AS5600 at `0x36`, SSD1306 at `0x3C`. |
| PA2 (2), PA3 (3) | Shared SPI clock and MOSI. Wire directly to MCP3008 CLK and DIN. Route through a 74HCT245 to MAX7219 CLK and DIN. |
| PA4 (4) | MCP3008 DOUT. Leave MAX7219 DOUT open. |
| PA5 (5) | MAX7219 LOAD through the 74HCT245. Fit a 10 kΩ pull-up to 3.3 V at PA5. |
| PA6 (6) | MCP3008 CS. Fit a 10 kΩ pull-up to 3.3 V. |
| PA9 | USART1 TX, 115200 baud, 8-N-1. |
| Power | VDD, VDDA, I²C devices, MCP3008 VDD and VREF use 3.3 V. The MAX7219 and 74HCT245 use 5 V. Use a common ground, set the buffer direction A to B, and drive OE low. |

The MAX7219 requires a 3.5 V input high. The buffer takes the 3.3 V STM32
signals and drives the matrix with 5 V logic. The bench connects ADC inputs
0, 1, 2, 3, and 7 to midrail, ground, reference, three-quarter reference,
and reference respectively. [ST reference manual RM0360](https://www.st.com/resource/en/reference_manual/rm0360-stm32f030x4x6x8xc-and-stm32f070x6xb-advanced-armbased-32bit-mcus-stmicroelectronics.pdf) ·
[MAX7219 datasheet](https://www.analog.com/media/en/technical-documentation/data-sheets/MAX7219-MAX7221.pdf) ·
[Other peripheral datasheets](circuit-peripherals.md)

## API and language bindings

Use the [standalone examples](stm32-spi-device-cards.md) to start a new
project. They show the named library calls in ACK EM BASIC, CrispBASIC,
CrispLogo, Cowgol, and ACK Pascal.

| Device | Use the API to |
| --- | --- |
| [MAX7219](circuit-api/max7219.md) | Select the SPI pins, set the intensity, and write a row of eight LEDs. |
| [MCP3008](circuit-api/mcp3008.md) | Select the SPI pins and read single-ended or differential channels. |
| [BH1750](circuit-api/bh1750.md) | Start a high-resolution conversion and read the lux measurement. |
| [AS5600](circuit-api/as5600.md) | Read angle counts, magnet status, and magnitude. |
| [SSD1306](circuit-api/ssd1306.md) | Initialize the OLED and write a column of eight pixels with the page API. |

The combined fixture's `spi-sensors` programs exercise the underlying
[Circuit service calls](circuit-peripherals.md). These calls return −1
for invalid arguments, −2 for a held I²C line, and −3 for an I²C NACK.
SPI provides no acknowledgement. The ADC example detects a disconnected
MISO wire by comparing the returned code to a known input.

## Build and verify

Use Arm GNU Toolchain with newlib-nano, ACK with its RP2040 Thumb platform
built, CrispBASIC with the portable integer Circuit target, the compact
Logo C89 compiler with Circuit support, and a Cowgol source checkout. The
tested Arm GNU version was 14.2.Rel1. The ACK build used `f88e0ebbe` and
the CrispBASIC compiler used `8a29a23`.

```sh
export ACK=/path/to/ack/staging/bin/ack
export CRISPBASIC=/path/to/crispbasic/bin/crispbasic.mjs
export LOGOC=/path/to/logoc
export COWGOL_SOURCE=/path/to/cowgol
tools/build-stm32f030-spi-sensors.sh /tmp/stm32-spi-sensors
```

The build produces five raw flash images for address `0x08000000`. It
enforces 16 KiB flash and limits static allocations to leave stack space
in 4 KiB RAM. ACK uses an 8 KiB application window and an AAPCS bridge to
the same GPIO driver built by Arm GNU in the upper 8 KiB. ACK BASIC uses a
small runtime for integer DATA and the example's console, and ACK Pascal
calls the same console through `clreport`. The two ACK builds cover these
embedded language subsets. CrispLogo uses smaller procedures to bound the
generated C stack on this board.

From the CrispWright checkout with its locked board and circuit dependencies
installed, replay the images against the shipped schematic.

```sh
for language in ack-basic crispbasic logo cowgol pascal; do
  node scripts/verify-crisplib-spi-sensors-firmware.mjs \
    "/tmp/stm32-spi-sensors/$language.bin" stm32f030
done
```

The replay checks two cold boots and a disconnected MISO per image. It
asserts 24 matrix frames, seven ADC frames, all 60 I²C frames, the display
contents, I²C open-drain pin use, measured clock intervals, and firmware
rejection of the disconnected ADC. Physical STM32F030 testing is pending.
