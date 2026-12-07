# STM32F030 SPI and I²C peripherals

Open **Circuit → Examples** in Brickwright and search for **CrispLib STM32**.
Choose ACK EM BASIC, CrispBASIC, CrispLogo, Cowgol, or ACK Pascal and switch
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

The port calls [the shared Circuit service implementation](../c/core/spi-sensor-circuit.h).
Each call takes a service number and four operands. Fill unused operands with
zero. Select the SPI device with service 22 before sending its commands.

| Consumer | Source and example call to write matrix row 1 |
| --- | --- |
| ACK EM BASIC | [spi-sensors-ack.bas](../examples/circuit/stm32f030/spi-sensors-ack.bas). Assign `OP%=24`, `A%=1`, `B%=129`, `C%=0`, `D%=0`. Then `CALL clbcircuit(OP%,A%,B%,C%,D%,R%)`. |
| CrispBASIC | [spi-sensors.bas](../examples/circuit/stm32f030/spi-sensors.bas). `R% = FNclcircuit(24,1,129,0,0)` |
| CrispLogo | [spi-sensors.lgo](../examples/circuit/stm32f030/spi-sensors.lgo). `make "result (clcircuit 24 1 129 0 0)` |
| Cowgol | [spi-sensors.cow](../examples/circuit/stm32f030/spi-sensors.cow). `var result := ClCircuit(24, 1, 129, 0, 0);` |
| ACK Pascal | [spi-sensors.p](../examples/circuit/stm32f030/spi-sensors.p). `result := clcircuit(24, 1, 129, 0, 0);` |

| Service | Operation and result | Example call operands |
| --- | --- | --- |
| 22 | Bind SPI mode 0 using SCK, MOSI, active-low CS, and MISO. Use 127 for transmit-only. Returns 0 on success. | `22,2,3,5,127` for the matrix or `22,2,3,6,4` for the ADC |
| 23 | Initialize MAX7219 in raw eight-row mode at intensity 0–15. Returns 0 on success. | `23,7,0,0,0` |
| 24 | Write one MAX7219 register. Registers 1–8 take row bytes, 9 sets decode mode, 10 sets intensity, 11 sets scan limit, 12 sets shutdown/normal, and 15 sets display test. Returns 0 on success. | `24,1,129,0,0` |
| 25 | Read ADC channel 0–7 in single-ended mode (1) or pseudo-differential mode (0). Returns a raw code from 0 to 1023. | `25,0,1,0,0` returns 512 |
| 26 | Start BH1750 continuous high-resolution mode and wait 180 ms at the default MTreg. Returns 0 on success. | `26,0,1,92,0` |
| 27 | Read and cache the BH1750 whole-lux measurement. A failed transfer invalidates the cached result. Returns 0 on success. | `27,0,1,92,0` |
| 28 | Read byte 0 (low) or byte 1 (high) of the last successful light sample. Combine as `lo + 256 * hi` in a wide integer. | `28,0,0,0,0` returns 64 and `28,1,0,0,0` returns 156 |
| 29 | Read AS5600 selector 0 raw angle, 1 filtered angle, 2 magnet status, 3 AGC, or 4 magnitude. Both angle values have 4096 counts per turn. | `29,0,1,0,0` returns 3072 for 270° |
| 30 | Initialize SSD1306 page mode at address 60 or 61. Returns 0 on success. | `30,0,1,60,0` |
| 31 | Write one vertical pixel byte. Encode the bus as `SCL*128+SDA` and the position as `page*128+column`. Bit zero is at the top. Returns 0 on success. | `31,1,60,1023,165` writes page 7, column 127 |

Invalid arguments return −1. I²C uses −2 for a line held low and −3
for an address or byte NACK. SPI has no peripheral acknowledgement.
The examples compare the returned ADC code to a known input, which
is how they detect the missing MISO connection.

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

From the Brickwright checkout with its locked board and circuit dependencies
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
