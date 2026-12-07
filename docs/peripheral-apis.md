# Using CrispLib peripherals with named operations

[Device API reference and examples by language](../README.md#circuit-peripheral-libraries)

Set up the bus and the device once, then call operations named for the
measurement or action. For an LCD, that means setting the cursor and
writing a string. For a color sensor, that means beginning the device
and reading clear-light counts.

Arduino's LiquidCrystal exposes `begin`, `setCursor`, and `print`.
Adafruit's TCS34725 library exposes `begin` and `getRawData`, with bus
and address supplied during setup. [Arduino LiquidCrystal](https://docs.arduino.cc/libraries/liquidcrystal/) ·
[Adafruit TCS34725 class reference](https://adafruit.github.io/Adafruit_TCS34725/html/class_adafruit___t_c_s34725.html)

CrispStrobe's MicroPython LCD takes the I²C object, address, and geometry
when constructed, then offers `clear`, `set_cursor`, and `print_line`.
The SH1106 library also shows when a buffered display needs an explicit
`show` after drawing. [CrispStrobe lcd_20x4](https://github.com/CrispStrobe/lcd_20x4) ·
[CrispStrobe sh1106-py](https://github.com/CrispStrobe/sh1106-py)

## Quick start with the TCS34725

In **Circuit → Examples**, search for **TCS34725 clear light**. Choose a
board and language, switch to **Sim mode**, and open the **Controller**
pane to see the serial result.

Wire SCL to PA0 and SDA to PA1 on the STM32F030 or STM32G030, each
with a 4.7 kΩ pull-up to 3.3 V. Connect the TCS34725 to the same supply
and ground. The port provides the bus ID `1` for this pair of pins,
and the device routines use the TCS34725's address `0x29`.
The examples check that the wired simulator returns 50,000 clear-light
counts and report `SENSOR OK` on success.

| Consumer | Application-level calls | Complete example |
| --- | --- | --- |
| ACK EM BASIC | `CALL clbtcsbegin(BUS%,STATUS%)`, then `CALL clbtcsreadclear(BUS%,LOW%,HIGH%,STATUS%)` | [ACK EM BASIC](../examples/circuit/stm32f030/tcs34725-ack.bas) |
| CrispBASIC | Call the Begin and ReadClear subroutines from the compact native program with `GOSUB 1000` and `GOSUB 1100`. The latter returns through `counts%`. | [CrispBASIC](../examples/circuit/stm32f030/tcs34725.bas) |
| CrispLogo | Use `(tcs.begin :bus)`, then `(tcs.read :bus)`. The named `tcs.clear.low` and `tcs.clear.high` reporters return the two octets. | [CrispLogo](../examples/circuit/stm32f030/tcs34725.lgo) |
| Cowgol | `Tcs34725Begin(bus)`, then `Tcs34725ReadClear(bus)` | [Cowgol example](../examples/circuit/stm32f030/tcs34725.cow) · [Reusable Cowgol binding](../bindings/cowgol/cgen/tcs34725.coh) |
| ACK Pascal | `crisp_tcs34725_circuit_begin(bus)`, then `crisp_tcs34725_circuit_read_clear(bus)` | [ACK Pascal](../examples/circuit/stm32f030/tcs34725.p) |

Begin returns 0 on success or a negative status. ReadClear takes a fresh
sample and returns either a 0–65,535 clear-light count or a negative
status. The compact ACK EM BASIC and CrispLogo examples use two octets to
retain the full unsigned range. In ACK BASIC, ReadClear sets both octets
and returns a status argument. In Logo, call `tcs.read` successfully
before reading the two octets. A measurement is
a count at the configured gain and integration time. [C API](../include/crisp/tcs34725_circuit.h) ·
[Sensor settings and status codes](i2c-sensor-snapshots.md#choose-a-sensor)

Build these examples with the [STM32 toolchain setup](stm32f030-spi-sensors.md#build-and-verify).
The compiler emits one flash image for each language.

```sh
# In CrispLib
for target in stm32f030 stm32g030; do
  tools/build-stm32f030-circuit.sh tcs34725 "/tmp/tcs34725-$target" "$target"
done

# In Brickwright
for target in stm32f030 stm32g030; do
  for consumer in ack-basic crispbasic logo cowgol pascal; do
    node scripts/verify-crisplib-sensor-snapshots.mjs \
      "$target" "/tmp/tcs34725-$target/$consumer.bin" color-quickstart
  done
done
```

## Displays and the rest of the library

The existing C HD44780 implementation takes a configured display
structure and supports clear, cursor positioning, and writing a string.
The Circuit-hosted CrispBASIC display binding also provides a
whole-string function. The native STM32 examples now add 20×4
geometry and whole-string output in all five consumer languages.
[C HD44780 header](../include/crisp/hd44780.h) ·
[CrispBASIC LCD text example](circuit-api-examples.md#writing-text-to-the-hd44780) ·
[Native STM32 display API](stm32-lcd20.md)

| Peripheral | Follow-on API work |
| --- | --- |
| HD44780 character LCD | Carry the qualified STM32 interface to the other native board providers and the Circuit-hosted editor. |
| Buffered OLED | [STM32 SSD1306](stm32-ssd1306.md) provides begin, fill, positioned text, and show with a 1,024-byte 128×64 framebuffer. The page-write API remains available for small targets. [STM32 SH1106](stm32-sh1106.md) uses the same drawing operations and flushes to the selected 128-column window within 132-column RAM. |
| INA219 and VEML7700 | Expose named readings with documented units, calibration and gain. Retain the raw-register operations for applications that configure their own conversion. |
| MPU6050 and SGP30 | Return labeled signed motion fields and named raw gas signals. A compensated air-quality API requires its own setup and measurements. |
| L293D and servo | [STM32 L293D](stm32-l293d.md) binds pins once and exposes forward, reverse, coast and brake. Carry the interface to other providers, then qualify a separate speed control and servo angle interface. |

The low-level Circuit services remain the portable route between
languages and board adapters. The device API can therefore offer named
operations and preserve the same error handling without copying
register-level code into each program. When a compiler profile limits
function names, strings, or numeric range, the associated examples show
the supported calling convention.
