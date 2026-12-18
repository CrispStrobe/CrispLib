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
by the two native calendar builds. The EEPROM block API is native C.
