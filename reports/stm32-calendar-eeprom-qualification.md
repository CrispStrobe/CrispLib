# STM32 DS3231 calendar and AT24C02C block transfers

The wired fixtures use the STM32F030F4 and STM32G030C6 with PA0 as SCL and
PA1 as SDA. The DS3231 responds at 0x68. The AT24C02C at 0x50 allows
writes, and the fixture at 0x51 has write protect asserted. The simulator
pins are bw-board ea44f2a875756a47fa55f806d81aa91a7e9f39df and
bw-circuit-ui 2778b12cbcd740047dfebdeef9d47479c54c1e3b.

The five calendar programs reject an invalid day before any I²C traffic.
Each compiled program then writes the seconds pointer and all seven
clock registers in one transaction. Reading the time uses a repeated
START and compares all fields, including weekday 5 for 29 February 2024.

| Consumer | STM32F030F4 firmware bytes | STM32G030C6 firmware bytes |
| --- | ---: | ---: |
| ACK EM BASIC | 12612 | 12608 |
| CrispBASIC | 7628 | 7616 |
| CrispLogo | 14624 | 14616 |
| Cowgol | 9096 | 9088 |
| ACK Pascal | 12612 | 12608 |

Build the calendar with the normal STM32 toolchain setup documented
in [the I²C firmware guide](../docs/stm32-i2c-peripherals.md).

```sh
tools/build-stm32f030-circuit.sh ds3231-calendar /tmp/calendar-f030 stm32f030
tools/build-stm32f030-circuit.sh ds3231-calendar /tmp/calendar-g030 stm32g030
```

From a Brickwright checkout that includes the calendar examples, run
`node scripts/verify-crisplib-native-calendar.mjs`. The replay uses the
exact firmware and wire JSON that the Circuit gallery indexes.

The C harness [stm32-clock-storage.c](../tests/serial-c/stm32-clock-storage.c)
also checks leap-day midnight, EEPROM page splits at offsets 8 and 16,
neighbors 6 and 18, the last three bytes at 253–255, write-protect
readback, and the NACK at the missing address. Build it with
`arm-none-eabi-gcc`, the same startup and flash linker script from
`examples/circuit/stm32f030`, the public includes and the
STM32 port headers. Link `c/core/i2c_gpio.c` and
`c/core/i2c_peripherals.c`. Use the same board profile defines and
linker settings as the calendar build. The native harness reports
`CLOCK STORAGE OK` over USART1. The portable
[serial contract test](../tests/serial-c/check.c) covers polling timeout,
bounds, reported progress and unchanged read suffix after a failed transfer.

On both board simulators, the EEPROM retained the written bytes at
offsets 7–17 and 253–255 when the simulated fixture was powered off
and on again.

These results apply to the wired simulators. The calendar call is included
by the two native calendar builds. The original block fixture calls the native C API directly.


## Native EEPROM block programs

The five language programs now call the named AT24C02 block API on
STM32F030F4 and STM32G030C6. They reject reversed pins, save ten bytes
starting at offset 7, and use the run-local buffer to verify all ten
bytes. A missing device returns a NACK and leaves the previous read in
the buffer. The wired replay verifies page boundaries, acknowledgment
polls, repeated START, untouched neighbors and write-protected storage,
and retention after simulated power cycling.

| Consumer | STM32F030F4 firmware bytes | STM32G030C6 firmware bytes |
| --- | ---: | ---: |
| ACK EM BASIC | 10040 | 10036 |
| CrispBASIC | 6048 | 6036 |
| CrispLogo | 14904 | 14896 |
| Cowgol | 7128 | 7120 |
| ACK Pascal | 10040 | 10036 |

The two CrispBASIC export projects rebuilt to the same bytes as the
images used in the replay. No physical hardware was used for these tests.

The board fixture uses PA0 for SCL and PA1 for SDA. In Circuit Examples,
open the AT24C02 EEPROM card, choose an STM32 chip and a language, and
start the simulation. Code Examples continue to offer the editable
hosted program. For the native CrispBASIC export, use the [STM32 source
program](../examples/circuit/stm32f030/at24c02-block.bas) with a profile
labeled AT24C02 EEPROM blocks (PA0/PA1).

Build all five native programs per board with the toolchain variables in
[the STM32 I²C guide](../docs/stm32-i2c-peripherals.md).

~~~shell
tools/build-stm32f030-circuit.sh at24c02-block /tmp/eeprom-f030 stm32f030
tools/build-stm32f030-circuit.sh at24c02-block /tmp/eeprom-g030 stm32g030
~~~

Run the installed firmware and check the I²C wire trace from a CrispWright
checkout with the matching Circuit package.

~~~shell
node scripts/verify-crisplib-native-eeprom.mjs
~~~
