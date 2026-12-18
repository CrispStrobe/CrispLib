# Circuit provider ABI

The [Circuit peripheral API](circuit-api/README.md) is the starting
point for programs that use buttons, motors, sensors, and displays.
This page defines the low-level call contract for language bindings,
board providers, and existing compact firmware.

## How the operation IDs work

`clcircuit(operation, a, b, c, d)` is a compact interface between the
language runtime and the board provider. One imported routine can invoke
many GPIO, I²C, and SPI operations. A board provider selects the operation
using the first argument and interprets the other four using that
operation's signature. Small language runtimes can share the same interface
even when they support different native calling conventions.

For example, `clcircuit(1, 13, 1, 0, 0)` means Configure Pin, with pin
13, mode 1 (output), and two unused arguments set to zero.
`clcircuit(2, 13, 1, 0, 0)` then means Write Pin, with pin 13 and level 1
(high). The first number selects an operation. The other numbers are
pin IDs, modes, levels, addresses, or values according to that operation.
C code can use constants such as `CL_CIRCUIT_MODE` from the
[public Circuit header](../include/crisp/circuit.h).

For application code, start with the named operations on the
[device API pages](circuit-api/README.md#device-reference). For example,
Cowgol's [`ClMotorForward(motor)`](circuit-api/l293d.md#motorforwardmotor)
takes a motor handle and calls the board provider through the shared
library. Use the table here to read or implement a compact binding.
The board's provider determines which operation IDs it implements.
[Target coverage](circuit-platforms.md)

## Consumer bindings

| Consumer | Calling convention |
| --- | --- |
| ACK EM BASIC | Assign numeric variables for the five operands and the result, then use `CALL clbcircuit(OP%,A%,B%,C%,D%,RESULT%)`. |
| CrispBASIC | Use `PROCpinMode`, `PROCdigitalWrite`, `FNdigitalRead`, and the helpers in `bindings/basic`. In the I²C helpers, `pins% = SCL * 256 + SDA`. Include `pcf8574.bas` before `hd44780.bas`. |
| CrispLogo | Use the compact C89 profile with `(clcircuit service a b c d)` as a reporter. |
| Cowgol | Include `circuit.coh` and use `ClCircuit(service, a, b, c, d)`. Use the include matching the EM word size. |
| ACK Pascal | Declare `function clcircuit(service, a, b, c, d: integer): integer; extern;`. The Circuit compiler links the provider. |

The EM routines take four nonnegative arguments after the operation ID and return an integer.
Use zero for unused operands. Each EM program can address one LCD instance
at a time. The standalone C and CrispBASIC libraries can address multiple
instances by passing the bus and address on each operation. The SPI selector is also per EM run.

| Operation ID | Arguments | Function |
| --- | --- | --- |
| 1 | pin, mode | Select input (0), output (1), or input with pull-up (2). |
| 2 | pin, level | Write output low (0) or high (1). |
| 3 | pin | Read solved digital level, 0 or 1. |
| 4 | milliseconds | Advance simulated time. |
| 5 | debounce state, level, samples | Return a new debounce state. Bit 0 holds the stable level. Start with state 0 or 1. |
| 6 | pin, duty %, period ms, cycles | Emit finite PWM on an output pin. Whole-millisecond high time rounds to nearest. End low. |
| 7 | enable, input A, input B, command | Coast (0), forward (1), reverse (2), or brake (3). Set all three as outputs first. The routine disables enable before changing direction. |
| 8 | SCL, SDA, address | Read the PCF8574 pin octet. Write 1 to a bit before using it as an input. |
| 9 | SCL, SDA, address, octet | Write the PCF8574 latch. Use 7-bit addresses 0x20–0x27 or 0x38–0x3f for the A variant. |
| 10 | SCL, SDA, address, backlight bit | Initialize and select a 16×2 display. |
| 11 | row, column | Move the cursor to a zero-based row and column. |
| 12 | character octet | Write one character. |
| 13 | None | Clear the display and return the cursor to home. |
| 14 | SCL, SDA | Read one coherent DS3231 snapshot at 0x68. |
| 15 | field index | Read a decimal field from the last successful snapshot. Indices 0–6 are seconds, minutes, hours, weekday, day, month, and two-digit year. |
| 16 | SCL, SDA, field index, decimal value | Adjust one DS3231 register. Hours use 0–23. |
| 17 | SCL, SDA, property | 0 reads oscillator-stop status, 1 reads signed quarter-degrees plus 512, and 2 clears oscillator-stop status. |
| 18 | SCL, SDA, address, code | Write a normal-mode volatile MCP4725 code, 0–4095. |
| 19 | SCL, SDA, address | Read the MCP4725 DAC register, 0–4095. |
| 20 | SCL × 128 + SDA, address, word | Read one AT24C02 byte, address 0x50–0x57, word 0–255. |
| 21 | SCL × 128 + SDA, address, word, octet | Write one EEPROM byte and allow 5 ms after STOP. |
| 22 | CLK, MOSI, CS, MISO | Select the SPI pins for the next operation. Use MISO 127 for transmit only. |
| 23 | intensity | Initialize a MAX7219 raw eight-row display at intensity 0–15. |
| 24 | MAX7219 register, octet | Update a row or display control register. |
| 25 | channel, single-ended flag | Read MCP3008 channel 0–7 in single-ended (1) or pseudo-differential (0) mode. |
| 26 | SCL, SDA, address | Start BH1750 continuous H-resolution mode and wait 180 ms at the default MTreg. |
| 27 | SCL, SDA, address | Read a whole-lux BH1750 measurement and cache it. |
| 28 | byte index | Return byte 0 (low) or byte 1 (high) from the valid cached BH1750 sample. Combine with `lo + 256*hi` in a wide integer. |
| 29 | SCL, SDA, selector | Read AS5600 data. Select 0 raw angle, 1 filtered angle, 2 magnet status, 3 AGC, or 4 magnitude. |
| 30 | SCL, SDA, address | Initialize a 128×64 SSD1306 in page mode with the internal charge pump. |
| 31 | SCL × 128 + SDA, address, page × 128 + column, octet | Write a vertical eight-pixel SSD1306 byte, bit 0 at the top. |
| 32 | SCL, SDA, address | Identify BMP280, select normal ×1 pressure/temperature sampling and wait 10 ms. |
| 33 | SCL, SDA, address | Read the BMP280 trim registers and a coherent raw sample, then cache the compensated readings. |
| 34 | selector | Read cached BMP280 temperature in centidegrees plus 4000 (0), or pressure in decapascals (1). |
| 35 | pin, high milliseconds, frame count | Emit 20 ms RC servo frames with either 1 ms or 2 ms high pulses. Configure the pin as an output. |
| 36 | SCL × 128 + SDA, address, sensor kind, 0 | Initialize a TCS34725, INA219, MPU6050, or VEML7700. Clear the cached snapshot. |
| 37 | SCL × 128 + SDA, address, sensor kind, 0 | Read a raw sensor snapshot. Return 0 on success and cache its words. SGP30 raw acquisition uses this service directly. |
| 38 | field, byte, 0, 0 | Read a cached byte. Byte 0 is low and byte 1 is high. [Sensor kind and field tables](i2c-sensor-snapshots.md) |
| 39 | packed LCD bus, address, geometry, backlight | Begin a character LCD with geometry 0 (16×2) or 1 (20×4) where the native provider supports it. |
| 40 | capture flag, 0, 0, 0 | On providers with LCD console routing, send standard output to the display with 1 or restore serial with 0. |
| 41 | enable, input 1, input 2, 0 | Configure an L293D channel and return a nonnegative handle. |
| 42 | handle, command, 0, 0 | Apply coast (0), forward (1), reverse (2), or brake (3) to a configured channel. |
| 43 | bus, address, controller, RAM column | Begin buffered OLED drawing. Controller 0 selects SSD1306 with column 0. Controller 1 selects SH1106 with a start column of 0–4. |
| 44 | ink, 0, 0, 0 | Fill the local OLED frame with ink 0 or 1. |
| 45 | x, y, ink, character octet | Draw one glyph into the local OLED frame. |
| 46 | 0, 0, 0, 0 | Show the local OLED frame on the panel. |
| 47 | capture flag, x, y, ink | Route compact native standard output to the OLED frame at a pixel position with 1. Restore serial with four zeros. |
| 48 | SER, SRCLK, RCLK, byte | Shift and latch an eight-bit value on a 74HC595. |
| 49 | QH, CLK, /SH/LD | Capture the 74HC165 inputs and return the byte. |
| 50 | SER, SRCLK, RCLK, digit | Write a seven-segment digit 0–15 through a 74HC595. Operand 16 clears it. |
| 51 | first row pin, first column pin | Scan a 4×4 switch matrix. Return 0 for no key, 1–16 for a single key, or −2 for an ambiguous scan. |
| 52 | channel, VREF in millivolts | Read TMP36 output through the selected MCP3008. Return millivolts. |
| 53 | R0, R1, R2, R3 | Select an explicit keypad row list where the provider supports it. |
| 54 | C0, C1, C2, C3 | Scan the configured rows with an explicit keypad column list. |
| 55 | near intensity, far intensity | Initialize two chained MAX7219 panels. |
| 56 | register, near value, far value | Send both MAX7219 values and latch them together. |
| 57 | SCL × 128 + SDA, address, output mV, reference mV | Write the nearest representable MCP4725 output voltage. |
| 58 | channel, reference mV | Read a single-ended MCP3008 input in millivolts. |
| 59 | part | Read BH1750 thousands of lux (0) or the remaining lux (1). |
| 60 | field, shunt milliohms | Read a converted INA219 result. |
| 61 | ADC channel, reference mV | Read a TMP36 through the selected MCP3008 and convert to tenths of a degree Celsius. |
| 62 | measured millivolts | Convert a TMP36 voltage to tenths of a degree Celsius. |
| 63 | sensor kind, field, view | Extract a converted result or decimal part from a sensor snapshot. |
| 64 | SCL, SDA, selector, zero code | Read AS5600 angle in tenths of a degree (0) or magnet presence (1). |
| 65 | None | Read cached BMP280 temperature in tenths of a degree Celsius. |
| 66 | helper, value A, value B, value C | Apply a digital bit or state helper without reading or writing a physical pin. |
| 67 | pin, active level, sample count, previous state | Read one GPIO sample, normalize its polarity, and return the updated button state. |
| 68 | SER, SRCLK, RCLK, glyph with decimal point flag | Write a seven-segment digit plus optional QH decimal point. |
| 69 | row mask | Write the same eight-bit pattern to all eight MAX7219 rows. |
| 70 | enabled | Write the HD44780 backpack backlight output with enable low. |
| 71 | x, y, ink | Modify one buffered OLED pixel. |
| 72 | year since 2000, packed month/day, hour, packed minute/second | Write the full DS3231 date and time, with calculated weekday, on a fixed native bus. |
| 73 | SCL, SDA | Select the bus for the complete calendar write. |

The hosted I²C bridge keeps short transfers in their existing request
format. Extended writes use headers 256–259 in the reserved address
range. Begin supplies the address and two byte counts in a single
word (address × 256 + write count × 16 + read count). Pair and octet
requests append data. Commit consumes the complete frame and produces
one bus transaction. Both counts zero request a write-address-only
probe. The limits are nine write octets and fifteen read octets.
The staging buffer belongs to the current run and pin pair. Rejected,
incomplete, or abandoned frames leave the bus untouched.


The selectors and argument encoding for operation 66 are defined in the
[digital helper header](../include/crisp/circuit_digital.h) and applied by the
[named bindings](../abi/circuit-api.json).

Command success is 0. Read operations return their documented value.
`-1` denotes invalid arguments, `-5` unavailable EM transport, `-3` an
I²C NACK, and `-4` a held bus. CrispBASIC's native pin functions report
invalid arguments as BASIC errors. Initialize the LCD again after a failed
LCD transfer.

The LCD adapter assumes PCF8574 P0=RS, P1=R/W, P2=E, P3=active-high
backlight, and P4–P7=D4–D7. It waits between commands and drives the
enable strobe explicitly. The saved fixture powers the display's backlight
independently. The simulator transport supports single-controller I²C with
a bounded wait for SCL to rise. Combined transfers carry up to three
write bytes and fifteen read bytes with a repeated START between
directions. The Pico GPIO transport can also handle larger frames.
In the BASIC host, a three-byte write appends a zero to the two
packed bytes. The controller ACKs intermediate read bytes and
NACKs the final byte.

## RTC, DAC, EEPROM, matrix, and ADC

The saved I²C fixture uses Uno A5 for SCL and A4 for SDA with 4.7 kΩ pull-ups.
DS3231 uses 0x68. The DAC's A0 strap selects 0x61. Its output drives a
100 kΩ measurement load. EEPROM 0x50 accepts writes and EEPROM 0x51 has
write protection wired high. An acknowledged EEPROM write can be
blocked by WP. Read the byte back when confirmation matters.

The DS3231 snapshot returns calendar fields for 2000–2099 in decimal,
with hours normalized to 24-hour time. Keep a field update within its
calendar limits. Each field adjustment is a separate register write.
For temperature, subtract 512 from the Circuit service result and
divide by four to obtain degrees Celsius. The C function returns signed
quarters through a separate output parameter.

CrispBASIC includes `i2c-transfer.bas` before the device library.
These helpers pack the Uno pads as `SCL * 128 + SDA`. The two original
PCF8574 and HD44780 BASIC helpers use `SCL * 256 + SDA`. Read BASIC RTC
fields after a successful snapshot and before issuing another serial
transaction.

For SPI, use D13 for clock, D11 for MOSI, D10 for active-low CS,
and D12 for MISO on the ADC. A pull-up on CS holds selection inactive
between frames. The transport uses mode 0, MSB first, with one selection
per two- or three-byte transfer. CrispBASIC includes `spi-transfer.bas`
and passes the packed result of `FNclspipins` to the selected library.
The MAX7219 bench uses transmit-only SPI. MCP3008 returns a raw 10-bit
code referenced to VREF.

This route qualifies the DS3231 time and temperature registers, volatile
DAC operation, AT24C02 byte access, a single LED matrix, and MCP3008 mode 0.
Alarm signalling, DAC EEPROM writes, EEPROM page writes and persistence,
matrix daisy chains, and physical board operation are separate scopes.

Driver behavior follows the device datasheets, with original MIT-licensed
provider and binding code. [TI L293D](https://www.ti.com/lit/ds/symlink/l293d.pdf)
· [NXP PCF8574/PCF8574A](https://www.nxp.com/docs/en/data-sheet/PCF8574_PCF8574A.pdf)
· [Hitachi HD44780U](https://cdn-shop.adafruit.com/datasheets/HD44780.pdf)
· [NXP I²C specification](https://www.nxp.com/docs/en/user-guide/UM10204.pdf)

The new drivers follow the manufacturer's serial timing and register formats.
[Analog Devices DS3231](https://www.analog.com/media/en/technical-documentation/data-sheets/DS3231.pdf)
· [Microchip MCP4725](https://ww1.microchip.com/downloads/aemDocuments/documents/OTH/ProductDocuments/DataSheets/22039d.pdf)
· [Microchip AT24C02C](https://ww1.microchip.com/downloads/en/DeviceDoc/AT24C01C-AT24C02C-AT24C04C-AT24C08C-Data-Sheet-20006141A.pdf)
· [Analog Devices MAX7219](https://www.analog.com/media/en/technical-documentation/data-sheets/MAX7219-MAX7221.pdf)
· [Microchip MCP3008](https://ww1.microchip.com/downloads/aemDocuments/documents/MSLD/ProductDocuments/DataSheets/MCP3004-MCP3008-Data-Sheet-DS20001295.pdf)


The environmental and display drivers follow [ROHM BH1750FVI Rev. C](https://cdn.velleman.eu/downloads/29/infosheets/bh1750fvi-e_datasheet.pdf),
[Bosch BMP280 Rev. 1.26](https://www.bosch-sensortec.com/media/boschsensortec/downloads/datasheets/bst-bmp280-ds001.pdf),
[ams OSRAM AS5600 DS000365](https://ams-osram.com/products/sensors/position-sensors/ams-as5600-position-sensor),
and [Solomon Systech SSD1306 Rev. 1.1](https://cdn.sparkfun.com/assets/b/2/f/3/8/SSD1306.pdf).
The servo uses 50 Hz framing. The saved fixture maps 1 ms and 2 ms to its
endpoints, and physical servo calibration varies by part. [Parallax standard servo](https://www.parallax.com/products/parallax-standard-servo)
