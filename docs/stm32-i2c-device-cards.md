# Individual I²C devices on STM32F030 and STM32G030

In a build from the [Brickwright qualification branch](https://github.com/CrispStrobe/brickwright/tree/feat/crisplib-pico2-dedicated-i2c),
open **Circuit → Examples** and search for the part number. Choose
**STM32F030** or **STM32G030**, then select a language. Start the simulator
and open the serial console. Success prints `I2C OK`, or `I2C-OK` in CrispLogo.

PA0 is SCL and PA1 is SDA. Pass 0 and 1 to functions that take separate pins.
The packed bus argument used by the LCD API is 1 on both boards. A
bidirectional level shifter connects the 3.3 V controller bus to the 5 V
device rail. The grounds join. The adapter uses TIM14 for bit timing and
USART1 on PA9 for the completion message.

| Device API | Address | What the example does |
| --- | --- | --- |
| [PCF8574](circuit-api/pcf8574.md) | `0x20` | Write 251 to sink P2 and light the LED. The held P0 changes readback to 250. |
| [HD44780 16×2](circuit-api/hd44780.md) | `0x27` | Write HI on the first row and OK at column 3 on the second row through the PCF8574 backpack. |
| [DS3231](circuit-api/ds3231.md) | `0x68` | Reject seconds 60, set seconds to 12, and read the complete snapshot with a repeated START. |
| [MCP4725](circuit-api/mcp4725.md) | `0x61` | Write and read code 2048. The wired output measures about 2.5 V. |
| [AT24C02](circuit-api/at24c02.md) | `0x50` | Write and read byte 91 at offset 7. Check the write-cycle delay before reading. |

## Source examples

Each device reference documents its named functions, arguments, return values,
and example calls in all five languages. The LCD lesson sends complete strings.
CrispBASIC and Cowgol call the named LCD text function. ACK EM BASIC and
ACK Pascal use the LCD write API with geometry 0 for 16×2. CrispLogo uses
the LCD console and prints one string at each cursor position.

| Device | ACK EM BASIC | CrispBASIC | CrispLogo | Cowgol | ACK Pascal |
| --- | --- | --- | --- | --- | --- |
| PCF8574 | [BASIC](../examples/circuit/stm32f030/pcf8574-ack.bas) | [BASIC](../examples/circuit/stm32f030/pcf8574.bas) | [Logo](../examples/circuit/stm32f030/pcf8574.lgo) | [Cowgol](../examples/circuit/stm32f030/pcf8574.cow) | [Pascal](../examples/circuit/stm32f030/pcf8574.p) |
| HD44780 16×2 | [BASIC](../examples/circuit/stm32f030/hd44780-ack.bas) | [BASIC](../examples/circuit/stm32f030/hd44780.bas) | [Logo](../examples/circuit/stm32f030/hd44780.lgo) | [Cowgol](../examples/circuit/stm32f030/hd44780.cow) | [Pascal](../examples/circuit/stm32f030/hd44780.p) |
| DS3231 | [BASIC](../examples/circuit/stm32f030/ds3231-ack.bas) | [BASIC](../examples/circuit/stm32f030/ds3231.bas) | [Logo](../examples/circuit/stm32f030/ds3231.lgo) | [Cowgol](../examples/circuit/stm32f030/ds3231.cow) | [Pascal](../examples/circuit/stm32f030/ds3231.p) |
| MCP4725 | [BASIC](../examples/circuit/stm32f030/mcp4725-ack.bas) | [BASIC](../examples/circuit/stm32f030/mcp4725.bas) | [Logo](../examples/circuit/stm32f030/mcp4725.lgo) | [Cowgol](../examples/circuit/stm32f030/mcp4725.cow) | [Pascal](../examples/circuit/stm32f030/mcp4725.p) |
| AT24C02 | [BASIC](../examples/circuit/stm32f030/at24c02-ack.bas) | [BASIC](../examples/circuit/stm32f030/at24c02.bas) | [Logo](../examples/circuit/stm32f030/at24c02.lgo) | [Cowgol](../examples/circuit/stm32f030/at24c02.cow) | [Pascal](../examples/circuit/stm32f030/at24c02.p) |

## Build and replay

Use the [STM32 compiler and ACK setup](stm32-i2c-peripherals.md#build-and-replay).
Run the build from CrispLib with the device and board you want.

```sh
tools/build-stm32f030-circuit.sh pcf8574 /tmp/stm32f030-pcf8574 stm32f030
tools/build-stm32f030-circuit.sh pcf8574 /tmp/stm32g030-pcf8574 stm32g030
```

From Brickwright, pass one of the emitted language images to the verifier.
It compares two cold boots, holds SCL and SDA low in separate runs, and
removes the addressed peripheral to confirm address NACK. It also checks
the idle rail voltages, pin release, standard-mode I²C timing, and the
behavior in the table. Coverage is for the wired simulator.

```sh
node scripts/verify-crisplib-stm32-i2c-device.mjs stm32f030 pcf8574 /tmp/stm32f030-pcf8574/crispbasic.bin
node scripts/verify-crisplib-stm32-i2c-device.mjs stm32g030 pcf8574 /tmp/stm32g030-pcf8574/crispbasic.bin
```

For an edited CrispBASIC program, open the matching circuit and choose **Export
CrispLib firmware project…** with the corresponding board and device profile.
Build the extracted ZIP with `sh build.sh` and load `build/crispbasic-result.json`
back into the same Code project. [Complete ZIP workflow](circuit-api/README.md#load-rebuilt-firmware-onto-your-circuit)
