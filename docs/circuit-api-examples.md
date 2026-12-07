# Circuit API examples

[Device API reference and examples by language](../README.md#circuit-peripheral-libraries)

Open a wired lesson from **Code Examples** or search by part name in
**Circuit → Examples**. Pick a language, then choose **Run in Circuit**.
The [platform guide](circuit-platforms.md) names the runtime behind each route.

`clcircuit` takes a service number and four integer operands. In unused slots
pass zero. The [complete service table](circuit-peripherals.md#consumer-bindings)
gives the argument order, result units and errors for every operation. This
example writes a high level to Uno D13 after configuring it as an output.

| Language | Output mode then write high |
| --- | --- |
| ACK EM BASIC | Set `OP%=1:A%=13:B%=1:C%=0:D%=0` and `CALL clbcircuit(OP%,A%,B%,C%,D%,RESULT%)`. Check `RESULT%=0`, change `OP%=2`, and call again. |
| CrispBASIC | `PROCpinMode(13, "output")` then `PROCdigitalWrite(13, 1)`. |
| CrispLogo | Use `(clcircuit 1 13 1 0 0)` then `(clcircuit 2 13 1 0 0)`. Test each result. |
| Cowgol | Include `circuit.coh` and call `ClCircuit(1, 13, 1, 0, 0)` then `ClCircuit(2, 13, 1, 0, 0)`. |
| ACK Pascal | Declare `function clcircuit(service, a, b, c, d: integer): integer; extern;` and call `clcircuit(1, 13, 1, 0, 0)` then `clcircuit(2, 13, 1, 0, 0)`. |

Translate each service call using the syntax above. CrispBASIC lessons include
their helper definitions. Native C code supplies the transports declared in
the headers.

| Device | Circuit calls and result | CrispBASIC and native C source |
| --- | --- | --- |
| GPIO button | `(1,2,2,0,0)` enables pull-up. `(3,2,0,0,0)` reads the pin. `(5,state,level,3,0)` yields the next debounce state. Keep its low bit for the debounced level. `(4,10,0,0,0)` advances 10 ms. | `FNdigitalRead(2)`, `FNcldebounce(state%,level%,3)`. [BASIC](../bindings/basic/gpio-debounce.bas) · [C GPIO API](gpio.md) |
| LED PWM | Set D13 to output, then `(6,13,25,20,3)` emits three 20 ms periods at 25% duty and ends low. | `PROCclpwm(13,25,20,3)` or `FNclpwmon(20,25)` for the computed 5 ms high time. [BASIC](../bindings/basic/gpio-pwm.bas) · [C GPIO API](gpio.md) |
| L293D | Set D9, D4 and D5 to output, then `(7,9,4,5,1)` drives forward. Commands 0, 2 and 3 coast, reverse and brake. | `PROCclmotor(9,4,5,1)`. [Complete examples and source map](l293d.md) |
| PCF8574 | `(9,19,18,32,255)` releases all bits. `(8,19,18,32,0)` returns the pin octet. Write a zero to drive a port bit low. | `FNclpcfwrite(4882,32,255)` and `FNclpcfread(4882,32)` use `SCL*256+SDA`. [BASIC](../bindings/basic/pcf8574.bas) · [C](../include/crisp/pcf8574.h) |
| HD44780 | `(10,19,18,39,0)` initializes the backpack LCD. `(13,0,0,0,0)` clears it. `(11,1,2,0,0)` positions the cursor, and `(12,65,0,0,0)` writes A. | `FNcllcdinit(4882,39,0)`, `FNcllcdclear(4882,39,0)`, `FNcllcdseek(4882,39,0,1,2)`, `FNcllcdput(4882,39,0,65)`. [BASIC](../bindings/basic/hd44780.bas) · [C](../include/crisp/hd44780.h) |
| DS3231 | `(14,19,18,0,0)` snapshots time, `(15,2,0,0,0)` reads the hour. `(16,19,18,2,12)` sets hour 12. Service 17 on the same pins uses property 0 for oscillator status, 1 for temperature, and 2 to clear oscillator stop. | `FNclrtcsnapshot(2450)`, `FNclrtcfield(2)`, `FNclrtcset(2450,2,12)`, `FNclrtcproperty(2450,1)`. [BASIC](../bindings/basic/ds3231.bas) · [C](../include/crisp/i2c_peripherals.h) |
| MCP4725 | `(18,19,18,97,2048)` sets half-scale. `(19,19,18,97,0)` reads the current code. | `FNcldacwrite(2450,97,2048)` and `FNcldacread(2450,97)`. [BASIC](../bindings/basic/mcp4725.bas) · [C](../include/crisp/i2c_peripherals.h) |
| AT24C02 | `(21,2450,80,7,91)` writes byte 91 at address 7. `(20,2450,80,7,0)` reads it back and can detect active write protect. | `FNcleepromwrite(2450,80,7,91)` and `FNcleepromread(2450,80,7)`. [BASIC](../bindings/basic/at24c02.bas) · [C](../include/crisp/i2c_peripherals.h) |
| MAX7219 | `(22,13,11,10,127)` selects transmit-only SPI. `(23,7,0,0,0)` initializes intensity 7. `(24,1,129,0,0)` writes the first row. Register 12 controls shutdown, 15 display test. | `FNclspipins(13,11,10,127)`, `FNclmatrixinit(pins%,7)`, `FNclmatrixreg(pins%,1,129)`. [BASIC](../bindings/basic/max7219.bas) · [C](../include/crisp/spi_peripherals.h) |
| MCP3008 | `(22,13,11,10,12)` selects SPI. `(25,2,1,0,0)` reads channel 2 single-ended. Set the second operand to 0 for differential mode. | `FNclspipins(13,11,10,12)` and `FNcladcread(pins%,2,1)`. [BASIC](../bindings/basic/mcp3008.bas) · [C](../include/crisp/spi_peripherals.h) |
| BH1750 | `(26,19,18,92,0)` starts at strapped address 0x5C. `(27,19,18,92,0)` reads it, then `(28,0,0,0,0)` and `(28,1,0,0,0)` return the two whole-lux bytes. | `FNcllightstart(2450,92)` then `FNcllightlux(2450,92)` returns a wide result. C writes an unsigned output. [BASIC](../bindings/basic/bh1750.bas) · [C](../include/crisp/circuit_devices.h) |
| AS5600 | `(29,19,18,0,0)` reads raw angle 0–4095. Multiply by 360/4096 to get degrees. Select 1–4 for filtered angle, magnet status, AGC or magnitude. Status bits 5, 4 and 3 mean detected, too weak and too strong. | `FNclangle(2450,0)`. [BASIC](../bindings/basic/as5600.bas) · [C](../include/crisp/circuit_devices.h) |
| SSD1306 | `(30,19,18,60,0)` initializes address 0x3C. `(31,2450,60,258,129)` paints pixels at the top and bottom of the byte in page 2, column 2. C can write a caller-owned span up to the end of one page. | `FNcloledinit(2450,60)` and `FNcloledput(2450,60,2,2,129)`. [BASIC](../bindings/basic/ssd1306.bas) · [C](../include/crisp/circuit_devices.h) |
| BMP280 | `(32,19,18,119,0)` starts the 0x77 sensor. `(33,19,18,119,0)` compensates a sample. Subtract 4000 from `(34,0,0,0,0)` and divide by 100 for °C. Multiply `(34,1,0,0,0)` by 10 for pascals. | `FNclbmpstart(2450,119)`, `FNclbmpsample(2450,119)`, `FNclbmpfield(0)` and `FNclbmpfield(1)`. Initialize `clBmpReady%=0` if querying before the first sample. [BASIC](../bindings/basic/bmp280.bas) · [C](../include/crisp/circuit_devices.h) |
| RC servo | Set D9 to output. `(35,9,2,35,0)` emits 35 frames with a 2 ms high time, then leaves D9 low. Use pulse 1 for the other end of the fixture's travel. | `FNclservo(9,2,35)` uses the GPIO PWM helper. `FNclservoduty(2)` returns 10 percent. [BASIC](../bindings/basic/servo.bas) · [C](../include/crisp/circuit_devices.h) |
| Raw I²C sensors | On Uno A5/A4, call `(36,2450,104,3,0)` to initialize the MPU6050. Call `(37,2450,104,3,0)` to acquire all seven fields. For X acceleration, read the low octet with `(38,0,0,0,0)` and the high octet with `(38,0,1,0,0)`. | `FNclsensorinit(2450,104,3)`, `FNclsensorread(2450,104,3)`, then `FNclsensorbyte(0,0)` and `FNclsensorbyte(0,1)`. [Five sensor APIs, wiring, and firmware](i2c-sensor-snapshots.md) |

For the combined I²C devices, a BASIC bus value of 2450 encodes Uno A5
and A4 as `19*128+18`. [`FNcli2cx`](../bindings/basic/i2c-transfer.bas)
writes zero to two bytes and reads zero to eight bytes with a repeated
START between phases. `FNserialByte(index%)` reads each cached response
byte. [SPI helpers](../bindings/basic/spi-transfer.bas) use frames selected by
`FNclspipins`. Read cached bytes before issuing a new transfer.

## Writing text to the HD44780

For whole-string native STM32 examples, see the [20×4 LCD guide](stm32-lcd20.md).

For native F030 and G030 firmware, see the [STM32 LCD API and five language examples](stm32-i2c-peripherals.md#write-text-in-each-language).

In **Circuit → Examples → CrispLib HD44780**, the CrispBASIC lesson positions
the cursor and calls [`FNcllcdtext`](../bindings/basic/hd44780.bas) with a
string. The ACK EM BASIC lesson sets `TEXT$`, `ROW%`, and `COLUMN%` and calls
its `Write TEXT$` subroutine. That subroutine uses `ASC(MID$(TEXT$,INDEX%,1))`
to send each character through operation 12. CrispLogo, Cowgol, and ACK Pascal
can use the same cursor and byte operations from the table above in their own
string loops. Each cell holds a byte interpreted by the LCD's character ROM.

This CrispBASIC excerpt assumes the Uno A5/A4 fixture at I²C address `&27`
and the helper library included in the example. `PROCcheck` in the lesson
reports any nonzero result.

```basic
lcdPins% = 19 * 256 + 18
lcdAddress% = &27
backlight% = 0
PROCcheck(FNcllcdinit(lcdPins%, lcdAddress%, backlight%))
PROCcheck(FNcllcdseek(lcdPins%, lcdAddress%, backlight%, 0, 0))
PROCcheck(FNcllcdtext(lcdPins%, lcdAddress%, backlight%, "CRISP"))
PROCcheck(FNcllcdseek(lcdPins%, lcdAddress%, backlight%, 1, 2))
PROCcheck(FNcllcdtext(lcdPins%, lcdAddress%, backlight%, "OK"))
```

The first row starts with `CRISP`. The second starts with two blank cells
followed by `OK`. `FNcllcdtext` writes from the current cursor and returns the
first bus error or zero. An empty string writes no bytes. Native C callers
can use `crisp_hd44780_text(lcd, "CRISP")` with the same cursor behavior and
a NUL-terminated string. [C API](../include/crisp/hd44780.h) ·
[C implementation](../c/core/hd44780.c)
