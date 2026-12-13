# Native CrispLib circuit examples on STM32G030

In Brickwright, open **Circuit → Examples** and search for **CrispLib
STM32G030**. Each bench has an entry for ACK EM BASIC, CrispBASIC,
CrispLogo, Cowgol, and ACK Pascal. Open an entry and switch to **Sim mode**.
Each card includes an STM32G030 schematic and its own native Cortex-M0+
flash image.

| Bench | What to try | Wiring, API, and examples in all five languages |
| --- | --- | --- |
| GPIO, motor and servo | Press and release the button. The LED changes duty cycle, the L293D drives the motor in both directions, and the servo visits both endpoints. | [GPIO, debounce, LED PWM, L293D and servo guide](stm32f030-gpio-motor.md) |
| SPI and I²C | Run the firmware to update the MAX7219 matrix and SSD1306 display and read the MCP3008, BH1750 and AS5600. | [SPI and I²C guide](stm32f030-spi-sensors.md) |
| Shift registers, digit and TMP36 | Watch the LED pattern and read the temperature sensor through the MCP3008. | [STM32 peripheral guide](stm32-gpio-peripherals.md) |
| 4×4 keypad | Run with R2/C1 held and release it between scans. | [Keypad wiring and sources](stm32-gpio-peripherals.md#wiring-and-api) |

The GPIO and SPI/I²C benches share the F030 pin assignments and language APIs. The
GPIO bench uses PA2–PA7. The sensor bench uses PA0/PA1 for I²C and
PA2–PA6 for SPI. PA9 is USART1 TX at 115200 baud on both benches. Each
fixture has its own wiring and firmware.

The G030 profile starts with the 16 MHz HSI, configures TIM14 for a 1 MHz
counter, and selects the G030 RCC and GPIO addresses. The images use the
32 KiB flash and 8 KiB SRAM limits of the STM32G030C6. The LQFP48 package
exposes the GPIO and USART pins used here. Physical G030 board testing is
pending. [Shared port registers](../c/ports/stm32f030/stm32-registers.h) ·
[ST datasheet DS12991](https://www.st.com/resource/en/datasheet/stm32g030f6.pdf) ·
[ST reference manual RM0454](https://www.st.com/resource/en/reference_manual/rm0454-stm32g0x0-advanced-armbased-32-bit-mcus-stmicroelectronics.pdf)

See the [character LCD and I²C guide](stm32-i2c-peripherals.md) for a third bench covering the HD44780, expander, clock, DAC and EEPROM. The [sensor snapshot guide](i2c-sensor-snapshots.md#native-stm32-sensor-firmware) covers the separate color, current, motion, light, and raw gas bench.

## Build and replay

Set up the [ARM and language compilers](stm32f030-spi-sensors.md#build-and-verify).
Pass `stm32g030` to the shared build script to select the G030 memory and
clock profile.

```sh
# In CrispLib
tools/build-stm32f030-circuit.sh gpio-motor /tmp/stm32g030-gpio stm32g030
tools/build-stm32f030-circuit.sh spi-sensors /tmp/stm32g030-spi stm32g030

# In Brickwright
for consumer in ack-basic crispbasic logo cowgol pascal; do
  node scripts/verify-crisplib-gpio-motor-firmware.mjs \
    "/tmp/stm32g030-gpio/$consumer.bin" stm32g030
  node scripts/verify-crisplib-spi-sensors-firmware.mjs \
    "/tmp/stm32g030-spi/$consumer.bin" stm32g030
done
```

All ten images passed two cold boots in the wired simulator. The GPIO
replay checks button bounce, LED current and duty, motor motion and
reset behavior, and 20 ms servo frames. The sensor replay checks seven ADC
frames, 24 matrix frames and 60 I²C frames per boot, plus rejection of
a disconnected MISO line.
