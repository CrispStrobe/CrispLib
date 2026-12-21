# Circuit peripheral API

Each device page gives its wiring, function arguments, return values, and
examples for the five languages. The examples use Circuit pin numbers
for the selected board. I²C addresses are 7-bit and unshifted.

## Run an example in CrispWright

Open **Circuit → Examples**, search by part name, and choose a board and
language. You can also load the same circuit and use **Run in Circuit**
with code you paste into the Code editor. An editable Circuit example
talks to the simulated circuit through a runtime bridge. A card with a
native ROM, HEX, or UF2 image executes the board's instructions in the
simulator. The supported combinations are listed in the platform guide.
[Platform coverage and board pin maps](../circuit-platforms.md)

## Device reference


| Devices | Reference pages |
| --- | --- |
| GPIO and input | [Buttons and GPIO](gpio.md), [LED PWM](led-pwm.md), [4×4 keypad](keypad-4x4.md), [PCF8574 GPIO expander](pcf8574.md), [MCP23017 GPIO expander](mcp23017.md) |
| Shift registers | [74HC595 output](74hc595.md), [74HC165 input](74hc165.md) |
| Motors | [L293D motor driver](l293d.md), [RC servo](servo.md) |
| Displays | [HD44780 LCD](hd44780.md), [MAX7219 LED matrix](max7219.md), [Seven-segment digit](seven-segment.md), [SSD1306 OLED](ssd1306.md), [SH1106 OLED](sh1106.md) |
| Clock and storage | [DS3231 real-time clock](ds3231.md), [AT24C02 EEPROM](at24c02.md), [DS1307 real-time clock](ds1307.md) |
| Analog and power | [MCP3008 ADC](mcp3008.md), [MCP4725 DAC](mcp4725.md), [INA219 shunt and bus monitor](ina219.md) |
| Light and color | [BH1750 light sensor](bh1750.md), [VEML7700 light sensor](veml7700.md), [TCS34725 color sensor](tcs34725.md) |
| Position and motion | [AS5600 angle sensor](as5600.md), [MPU6050 motion sensor](mpu6050.md), [ADXL345 accelerometer](adxl345.md) |
| Environmental sensors | [TMP36 temperature](tmp36.md), [BMP280 pressure and temperature](bmp280.md), [SGP30 raw gas signals](sgp30.md), [DS1621 thermometer](ds1621.md), [SHT3x humidity and temperature](sht3x.md) |
| Radio | [nRF24L01+ 2.4 GHz radio](nrf24.md) |

## Use the named functions in your code

| Language | How to call the library |
| --- | --- |
| ACK EM BASIC | The Circuit compiler links the bindings. Put input values in integer variables, then call a named routine with a final result variable. For example, after assigning the three bus variables, write `CALL clbdacread(SCL%, SDA%, ADDRESS%, CODE%)`. |
| CrispBASIC | At the top of the program write `REM USE CRISPLIB mcp4725`, then call `FNCircuitDacRead(19, 18, 97)`. The Circuit runner adds the requested BASIC definitions during execution. Separate library names with commas to include several. |
| CrispLogo | Circuit compilation supplies the named reporters. Call `(cldacread 19 18 97)` where you need a result. |
| Cowgol | Include `cowgol.coh`, `circuit.coh`, then `peripherals.coh`. Call `ClDacRead(19, 18, 97)` and use the returned `int16`. |
| ACK Pascal | Declare the external functions in the declaration section. For example, `function ClDacRead(scl, sda, address: integer): integer; extern;`. Then call `ClDacRead(19, 18, 97)` in the program body. |

[ACK BASIC binding source](../../bindings/ack/circuit_basic.c) ·
[CrispBASIC library definitions](../../bindings/circuit/basic.json) ·
[CrispLogo reporters](../../bindings/circuit/peripherals.lgo) ·
[Cowgol include](../../bindings/circuit/peripherals.coh) ·
[ACK Pascal declarations](../../bindings/circuit/peripherals.p.inc)

### Status and measurements

Commands and snapshot updates return 0 on success. A negative result
reports an error. Read functions return a nonnegative value on success.
Check the returned value before using it as a new handle, reading
cached fields, or proceeding to the next hardware operation.

Several sensors report unsigned 16-bit measurements through two
separately checked bytes. Read both immediately after the same
snapshot. Combine them in a wide integer as `low + 256 * high`.
For a signed field, subtract 65536 when that unsigned value is
32768 or larger. On a 16-bit target without a wider integer, keep
the two bytes until you can convert them based on the field's signedness.
The device page states the units, scaling, and signedness.

## Tested quick starts

The programs linked below ran in ACK EM BASIC, CrispBASIC, CrispLogo,
Cowgol, and ACK Pascal on CrispWright’s wired Uno R3 simulator in local
Chromium. Every run checked the exact console result, power-off state,
and released GPIO drives. The fixture checks also inspected modeled
pin timing, rotation, voltages, display bytes, and memory where applicable.
[Wired replay and assertions](https://github.com/CrispStrobe/crispwright/blob/main/scripts/verify-crisplib-circuit.mjs)

| Device page | What the replay checked | Console result |
| --- | --- | --- |
| [GPIO](gpio.md#quick-start) | Output high at 0 ms and low at 50 ms. | `0` |
| [LED PWM](led-pwm.md#quick-start) | Three 400 ms periods, with rising edges at 0, 400, and 800 ms. | `0` |
| [L293D motor channel](l293d.md#quick-start) | Forward rotation for a 250 ms program delay, then coast. | `0` |
| [PCF8574 I/O expander](pcf8574.md#quick-start) | Port readback is 254. | `254` |
| [HD44780 16×2 display](hd44780.md#quick-start) | Row 1 shows CRISP. Row 2 shows OK starting at column 3. | `0` |
| [DS3231 clock](ds3231.md#quick-start) | The sampled seconds field is zero on the scripted clock. | `0` |
| [MCP4725 DAC](mcp4725.md#quick-start) | Output code 2048 produces 2.5 V on the model. | `2048` |
| [AT24C02 EEPROM](at24c02.md#quick-start) | Address 7 holds 91 and a bus read returns that byte. | `91` |
| [MAX7219 matrix](max7219.md#quick-start) | The display’s first row contains the bit pattern 129. | `0` |
| [MCP3008 ADC](mcp3008.md#quick-start) | Channel 0 at midrail returns 512. | `512` |
| [BH1750 light sensor](bh1750.md#quick-start) | The scaled light sample has high byte 156. | `156` |
| [AS5600 angle sensor](as5600.md#quick-start) | The magnet status is 32, indicating a detected magnet. | `32` |
| [SSD1306 OLED](ssd1306.md#quick-start) | The first framebuffer byte is 255, lighting the first eight pixels of column 0. | `0` |
| [BMP280 pressure sensor](bmp280.md#quick-start) | The pressure reading uses the fixture value 9876. | `9876` |
| [RC servo](servo.md#quick-start) | Twenty 1 ms pulses, followed by twenty 2 ms pulses. | `0` |
| [TCS34725 color sensor](tcs34725.md#quick-start) | The clear-light snapshot has high byte 195. | `195` |
| [INA219 power monitor](ina219.md#quick-start) | The shunt-voltage snapshot has high byte 251. | `251` |
| [MPU6050 IMU](mpu6050.md#quick-start) | The X-axis acceleration snapshot has high byte 16. | `16` |
| [VEML7700 light sensor](veml7700.md#quick-start) | The light sample has high byte 156. | `156` |
| [SGP30 gas sensor](sgp30.md#quick-start) | The hydrogen snapshot has high byte 38. | `38` |
| [74HC595](74hc595.md#quick-start) | QA through QH latch the byte 165. | `0` |
| [74HC165](74hc165.md#quick-start) | The strapped inputs read back as 165. | `165` |
| [Seven-segment display](seven-segment.md#quick-start) | The display shows A, blanks, then shows A again. | `0` |
| [4×4 keypad](keypad-4x4.md#quick-start) | The held R2/C1 key reads as 10. | `10` |
| [TMP36](tmp36.md#quick-start) | Simulated 25 °C at a 5 V reference gives a 747 mV reconstruction. | `747` |

The [SH1106 quick start](sh1106.md#quick-start) uses native STM32
firmware. Its [firmware replay](../stm32-sh1106.md#build-and-verification)
checks controller transactions and the rendered frame.

## Build firmware

Start with the board recipe linked from the device page. It supplies
the provider, startup code, clock, and I/O definitions for that target.
A named function requires its underlying operation to be available on
that provider.

- **C and ACK Pascal** link [c/core/circuit_api.c](../../c/core/circuit_api.c)
  with the board provider. Pascal declarations are in the include above.
  The native C header is [include/crisp/circuit_api.h](../../include/crisp/circuit_api.h).
- **ACK EM BASIC** links the same C facade plus
  [bindings/ack/circuit_basic.c](../../bindings/ack/circuit_basic.c).
  For counted LCD or OLED strings, also link
  [c/core/circuit_text.c](../../c/core/circuit_text.c) and
  [bindings/ack/circuit_text_basic.c](../../bindings/ack/circuit_text_basic.c).
- **CrispLogo** includes the selected reporters from
  [peripherals.lgo](../../bindings/circuit/peripherals.lgo) in the source
  before compiling with the Circuit-enabled compact compiler.
- **Cowgol** adds [bindings/circuit](../../bindings/circuit) and the
  provider's `circuit.coh` directory to its include search path.
  Include `lcd-text.coh` for the whole-string LCD helper in native builds.
- **CrispBASIC** uses the same named calls in the hosted interpreter and
  when building compact firmware. The compact profile accepts text literals
  for LCD and OLED calls and signed 16-bit integers as peripheral arguments.
  Board-specific calls such as 20×4 initialization and buffered OLED drawing
  require the native provider listed on the device page.

### Export a CrispBASIC firmware project from CrispWright

Open your CrispBASIC program in the Code Editor. In the **…** menu, choose
**Export CrispLib firmware project…**, then choose the board and peripheral.
The ZIP contains your BASIC source, CrispLib's provider, a reference
schematic, and a README with the toolchain and build commands. Extract the
ZIP and run `sh build.sh` with the tools listed in that README to build a
native image. Keep the pin arguments in your program in sync with the
reference wiring or your own circuit.

The preset exports cover the L293D on Uno, Nano, Pico, STM32F030, STM32G030,
W65C22, and Z80/CP/M. They also cover HD44780 20×4 on Pico and both STM32
profiles, and SSD1306, SH1106, and TCS34725 on both STM32 profiles.

### Load rebuilt firmware onto your circuit

1. Open the saved circuit and its CrispBASIC draft in CrispWright. Choose
   **Export CrispLib firmware project…** and select a recipe. The chooser
   lists the recipes that match the board on the open circuit.
2. Extract the ZIP and run `sh build.sh`. With an authored circuit open, the
   export includes `circuit.json` and the build writes
   `build/crispbasic-result.json`.
3. Return to the same project in the Code Editor. Choose **Load rebuilt
   CrispLib firmware…** and select `crispbasic-result.json`. Switch to
   **Circuit → Sim** to run it.

The result file associates the native image with the source, wiring, board,
and CrispLib provider used by the build. Export and build again after changing
the source, wiring, board, or installed provider. A rejected import leaves
the previously loaded firmware and circuit in place.

Save the CrispWright project to keep the BASIC draft, wiring, and firmware
recipe together. After reopening, the export chooser preselects that recipe
if it still matches the board. Keep the separately built
`crispbasic-result.json` if you want to load the same firmware again.
[Wired editor replay](https://github.com/CrispStrobe/crispwright/blob/main/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#import-a-local-build-onto-the-same-circuit)

### Compile a CrispBASIC program

The board recipe usually runs this step for you. To compile a program of
your own, use a CrispBASIC compiler with `--crisplib-circuit-api`. Set
`CRISPLIB` to an absolute path to the matched CrispLib checkout.

```sh
crispbasic compile motor.bas --target native --numeric-profile portable-integer \
  --allow-crisplib-circuit \
  --crisplib-circuit-api "$CRISPLIB/bindings/circuit/basic-native.json" \
  --emit-c -o motor.c
```

This emits C89. Build it with your board toolchain and the recipe's startup
code and provider. Add `$CRISPLIB/include` to the C include path and link
`c/core/circuit_api.c`. Also link `c/core/circuit_text.c` if you use the
whole-string LCD or OLED functions. For CP/M or the Eater board, the
firmware recipes select `cpm8080` or `eater6502`, which already use the
portable-integer profile.

The `REM USE CRISPLIB` comment selects libraries when you choose **Run in
Circuit** in CrispWright. For firmware builds the command above supplies
the signatures, and the linked provider supplies the pin and bus behavior.
Copy pins and addresses from your board's wired example. The CrispBASIC
L293D example has native simulator coverage on Uno, classic Nano, Pico,
STM32F030, STM32G030, the Eater 6502 with W65C22, and Z80/CP/M. The 20×4
LCD example has native coverage on Pico and both STM32 profiles.
Buffered OLED text and the TCS34725 clear-light example have native
coverage on both STM32 profiles.

The [provider ABI](../circuit-peripherals.md) describes the operation IDs
needed when implementing a new board port.
