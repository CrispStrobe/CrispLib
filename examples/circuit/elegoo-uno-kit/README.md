# First programs for the ELEGOO UNO R3 starter kit

On an Uno, [install the CrispLib ZIP](../../../bindings/arduino/README.md)
and open a sketch from **File → Examples → CrispLib**. These use discrete
modules. Each row lists one device's wires so you can also try it alone.

| Device | Uno signal wiring | Power and setup |
| --- | --- | --- |
| DS1307 | SDA A4, SCL A5 | 5 V and GND. Use the module's specified backup cell. Set a valid timestamp with `adjust`. [Circuit Designer bench](ds1307-uno.json) |
| HC-SR04 | TRIG D2, ECHO D3 | 5 V and GND. Leave at least 60 ms between measurements. |
| DHT11 | DATA A0 | Use 5 V and GND for the Uno and a pull-up to the module supply if it has none. Give the sensor two seconds before the first read. |
| RGB LED | Red D6, green D5, blue D3 | One 220 Ω resistor per color. Common cathode to ground. [RGB wiring and polarity](../../../docs/circuit-api/rgb-led.md) |
| HC-SR501 PIR | OUT D7 | Wire VCC and GND by the board labels. [PIR wiring and warm-up](../../../docs/circuit-api/pir.md) |
| SG90 servo | Signal D9 | Use a servo supply with ground shared with the Uno. [Wiring and calibration](servo-sg90.md) |
| 74HC595 | SER D8, SHCP D9, STCP D10 | 5 V and GND. Tie OE low and SRCLR high. Run each LED through its own resistor. |
| LCD1602A | RS D12, E D11, LCD D4/D5/D6/D7 to Uno D5/D4/D3/D2. Ground LCD R/W. | 5 V and GND. Connect V0 to the contrast potentiometer wiper and power the backlight per the module markings. Use this sketch separately from `KitMotion`. |
| MAX7219 | DIN D11, CLK D13, CS/LOAD D12 | 5 V and GND. Use a regulated supply suitable for the lit LEDs. |
| 4×4 keypad | Rows D2–D5, columns D6–D9 | The keypad is a passive switch matrix. Check its ribbon pin order against the kit tutorial. |
| Rotary encoder | CLK D10, DT D11 in the combined-input example | [Edge capture examples](rotary-encoder.md) show the separate native and Arduino pin maps, including the switch. |
| QMI8658C IMU | SDA A4, SCL A5 | Use the supply and logic levels specified for your breakout. On a 5 V Uno bus, level-shift a 3.3 V-only breakout. [3.3 V simulation bench](qmi8658c-uno.json) |
| 5461AS with 74HC595 | SER D8, SHCP D10, STCP D9. D2–D5 drive the digit switches left to right. | Use one resistor per segment and four low-side transistors for the common cathodes. See the [multiplex wiring](#four-digit-display). |
| ULN2003 / 28BYJ-48 | IN1 D4 through IN4 D7, in order | Plug the stepper into the ULN2003. Use a regulated supply matched to the motor marking and join its ground to the Uno ground. |

## Analog inputs

[KitAnalog](../../../docs/circuit-api/analog-kit.md) reads the joystick and
thermistor. [KitCalibration](../../../docs/circuit-api/analog-kit.md#estimate-light-in-lux-or-water-depth-in-millimeters)
uses a photocell and the exposed-trace water probe with three reference points
per sensor.
The [sound module example](../../../docs/circuit-api/sound.md) uses A0 and D3
in a separate circuit and shows both microphone peaks and the module
comparator.

## Outputs and stored settings

The [timed outputs guide](../../../docs/circuit-api/uno-kit-io.md) shows how
to run a buzzer and relay while the main loop continues, then stop either
output. The [EEPROM block example](eeprom-block.md) saves and restores a
small record on the Uno and reports how many bytes needed programming.

## Read and control

- **Clock.** `begin()` checks I²C communication. `now(value)` fills a
  `DateTime` and returns `false` on a bus error or invalid time. Use
  `isRunning()` to distinguish running (`1`), stopped (`0`), and a bus
  error (negative). `adjust({year, month, day, hour, minute, second, weekday})`
  starts the oscillator and accepts years 2000–2099. Use a consistent convention
  for weekdays, such as Sunday = 1. `setRunning`, `squareWave`, `readRam`
  and `writeRam` expose the oscillator, SQW modes and 56 bytes of backed RAM.
  The SQW output is open drain and needs a pull-up. A full RAM transfer can
  span two Wire transactions on an Uno.
- **Ultrasonic.** `distanceCm()` and `distanceMm()` each trigger one bounded
  measurement and return `-1` for missing or out-of-range echoes. The conversion
  assumes room-temperature air. `averageCm(samples)` spaces the readings,
  skips invalid echoes and drops the lowest and highest if at least three
  echoes are valid. Aim at a flat object 2–400 cm away. Narrow or
  angled obstacles can return no echo.
- **DHT11.** `read(celsius, percent)` returns both readings or `false`. A new
  sample briefly blocks the caller. Calls within two seconds reuse the last
  result, including a failed read. Call `poll` in a fast loop to wait out the
  start pulse without blocking. It reports `Waiting`, `Ready` or `Error`
  and still captures the roughly 5 ms response synchronously. Check the pull-up and wiring if it keeps
  returning `false` after the startup delay.
- **74HC595.** `write` sets all eight outputs, `writePin` changes Q0–Q7 while
  preserving the other bits, and `output()` reports the nearest chip's last
  written byte. With a chain, use `writeChain` to send the farthest chip's
  byte first. After a chained write, keep using `writeChain` to preserve
  all device outputs.
- **LCD1602A.** `begin()` initializes the direct-wired four-bit display.
  `print` accepts Arduino text and numbers. Use `setCursor(column, row)` with
  indices from zero, then `clear`, `home`, `scrollLeft`, `scrollRight`,
  `display`, `cursor` and `blink` as needed. After `createChar(slot, rows)`,
  call `setCursor` before writing that character slot.
  **KitLCDEntry** demonstrates `rightToLeft()`, `leftToRight()` and
  `autoscroll()`. Use `autoscroll(false)` to stop shifting on each write.
  The sample writes `CBA` from column 2 so the screen reads `ABC`, then
  clears to `Ready` and a custom glyph.
- **MAX7219.** `pixel(row, column, on)`, `row(index, byte)`,
  `column(index, byte)`, `clear()`, `brightness(0..15)` and `sleep(enabled)`
  control the nearest matrix by default. Rows and columns start at zero,
  with the most significant bit at column 0.
  **KitMatrixChain** connects the first panel's DOUT to the second panel's
  DIN and shares CLK, LOAD, power and ground. Pass an extra
  `uint8_t rows[1][8]` buffer to the constructor for the second panel.
  Keep the buffer alive for the life of the driver. `begin()` initializes
  the whole chain. Pass an optional trailing device index to target a
  panel, for example `matrix.pixel(0, 1, true, 1)`.
  [MAX7219 chain wiring and timing](https://www.analog.com/media/en/technical-documentation/data-sheets/MAX7219-MAX7221.pdf#page=10)
- **Keypad.** Call `update()` each loop. `firstPressed()` gives the first
  new key from the default layout, or pass your own row-major 16-character
  layout. `pressed`, `released` and `down` return bit masks. The kit membrane
  has no diodes, so an ambiguous rectangle leaves the previous stable state
  in place until the pattern becomes readable.
- **Rotary encoder.** Call `update()` continuously and use `position()` for
  the signed count. Start with `begin(4)` and try `begin(2)` or `begin(1)`
  if the encoder reports fewer counts than physical detents. Swap CLK and
  DT to reverse the sign. Long blocking reads can miss fast rotations.
- **Stepper.** `setSpeed` takes half-steps per second. Start near 250, then
  adjust for the load and supply. `moveTo` takes an absolute position relative
  to startup. Call `run` frequently while `moving` is true. `stop` holds the
  current position with the coils energized, while `release` de-energizes
  them. The gearbox's exact steps per revolution varies. Measure it if angle
  accuracy matters.

## Buzzers, relay, and EEPROM

[KitOutputs and KitEeprom](../../../docs/circuit-api/uno-kit-io.md) cover
the active and passive buzzers, the transistor-driven relay, and storage
that survives resetting the Uno.

## Remote and tag reader

- **KitInfrared** decodes the kit handset’s NEC button codes and repeats. Use the [IR wiring and first program](../../../docs/circuit-api/ir-nec.md).
- **KitRfid** reads a kit tag’s UID through the MFRC522 SPI reader. Use the [RFID wiring and first program](mfrc522.md).

## QMI8658C motion sensor

**KitImu** automatically probes `0x6A` and `0x6B`. The default setup is ±2 g,
±256 degrees/second and a nominal 112 Hz sample rate. `imu.read(sample)`
returns `1` for new data, `0` while waiting, or a negative status on error.
Use `sample.accel_g`, `sample.gyro_dps` and `sample.temperature_c` for scaled
values, or `readRaw` for signed sensor counts. `begin(address, &config)`
selects ranges, rate and low-pass filters. The I²C read locks the sample until
the last gyro byte. `end()` stops both sensors. The chip temperature is its
die temperature. [QST QMI8658C datasheet](https://www.qstcorp.com/upload/pdf/202210/13-52-27%20QMI8658C%20Datasheet%20Rev%20A%20(1).pdf)

## Four-digit display

**KitSevenSegment** uses the common-cathode 5461AS. Connect 74HC595 Q0–Q7 to
A–G and DP through individual segment resistors. Keep OE low and SRCLR high.
Use the board's display pin diagram to identify the segment and digit leads.
Connect each digit common to the collector of an NPN low-side switch, the
emitter to ground and the base to one of D2–D5 through a base resistor. The
example assumes a high signal turns its transistor on. Choose the resistors
for the display and the shift register's current limits.

`setNumber(123, 2)` shows `1.23`. The signed value is the integer with the
decimal point removed. `setText("Ab.C-")` uses the supported letters and can
attach a decimal point to a glyph. `setSegments` sets the raw patterns;
bit 0 is A, bit 6 is G and bit 7 is DP. `brightness(0..100)` sets the duty
cycle. Call `refresh()` frequently without blocking. The driver blanks the
previous digit before changing segments. For a single 5161AS, use the same
segment mapping and `crisp_seven_segment_glyph` with a 74HC595 and one common
cathode. [SevSeg display and polarity reference](https://github.com/DeanIsMe/SevSeg)

## Python boards

On MicroPython, copy [`uno_kit.py`](../../../bindings/micropython/uno_kit.py)
and [`micropython_pico.py`](micropython_pico.py) to the board. The example uses
the listed Uno numbers as Pico GPIO numbers for ultrasonic, ULN2003 and
74HC595. It uses GP0/GP1 for I²C and GP15 for a 3.3 V DHT11 data line.
On CircuitPython, copy `uno_kit.py` to `CIRCUITPY/lib` and
[`circuitpython_clock.py`](circuitpython_clock.py) to `code.py` for just the
clock example.

Run [`python_imu.py`](python_imu.py) on a Pico with MicroPython or CircuitPython
for the QMI8658C on GP0/GP1. Run
[`micropython_seven_segment.py`](micropython_seven_segment.py) on MicroPython
for the 5461AS with the same numbered GPIOs as the Uno sketch. With a 3.3 V
board, power a 74HC595 on 3.3 V if the LED wiring permits, or use level shifting.
Use the [RGB LED example](../../../docs/circuit-api/rgb-led.md) for three
PWM channels on either Python runtime. The [PIR example](../../../docs/circuit-api/pir.md)
shows warm-up and motion events over a single GPIO.
The [SG90 example](servo-sg90.md#micropython-and-circuitpython-on-a-pico)
uses calibrated pulses on GP9.
The [calibration example](../../../docs/circuit-api/analog-kit.md#estimate-light-in-lux-or-water-depth-in-millimeters)
uses GP26 and GP27 for light and water. Run the [sound example](../../../docs/circuit-api/sound.md#micropython-and-circuitpython)
separately on GP26 and GP3 with the guide's voltage translation.

With a 3.3 V board, level-shift the 5 V HC-SR04 echo and use bidirectional I²C
level shifting for DS1307 modules with 5 V pull-ups. A 74HC595 powered at 5 V
needs input level shifting from a 3.3 V board. A circuit with separate supplies
needs a common ground. [Adafruit HCSR04 wiring](https://learn.adafruit.com/ultrasonic-sonar-distance-sensors/python-circuitpython), [DS1307 datasheet](https://www.analog.com/media/en/technical-documentation/data-sheets/ds1307.pdf)

The Python clock returns `(year, month, day, hour, minute, second, weekday)` and
raises `OSError` on bus errors or `ValueError` on invalid fields. The MicroPython
sonar returns `None` when no distance is available. The included DHT11 sketch
uses MicroPython's standard `dht` module.

The [infrared sender examples](../../../docs/circuit-api/ir-nec.md#send-from-python-on-pico-or-esp32)
use a GP3-connected IR LED on Pico or a GPIO4-connected LED on ESP32.
They send the same three frames as the Uno sender.

The [nRF24L01+ MicroPython example](../nrf24/README.md#send-from-micropython-on-pico-or-esp32)
uses SPI on Pico or ESP32 and exchanges fixed or variable-length packets with
another radio. The host replay also pairs it with native Uno firmware.

### LCD1602 and MAX7219 on Pico

| Display | Pico output wiring | Run on either Python runtime |
| --- | --- | --- |
| Parallel LCD1602 | RS GP12, E GP11, LCD D4–D7 on GP5/GP4/GP3/GP2. Ground LCD R/W. | [Entry-mode demo](python_lcd_entry.py) with [lcd1602.py](../../../bindings/micropython/lcd1602.py) |
| Two MAX7219 matrices | SPI0 MOSI GP19, SCK GP18, LOAD GP17. First panel DOUT to second DIN. | [Chain demo](python_matrix_chain.py) with [max7219.py](../../../bindings/micropython/max7219.py) |

Use the kit's 5 V display power and a ground shared with the Pico. Drive
the 5 V module inputs through a buffer that accepts 3.3 V logic, such as a
74AHCT125. Wire the LCD contrast potentiometer and backlight as in the
Uno example. Leave the Pico's SPI input unconnected with the matrix.
[MAX7219 electrical and cascade specifications](https://www.analog.com/media/en/technical-documentation/data-sheets/MAX7219-MAX7221.pdf) · [HD44780U initialization reference](https://cdn-shop.adafruit.com/datasheets/HD44780.pdf#page=46)

Put each driver alongside its example on MicroPython, or in `CIRCUITPY/lib`
with its example saved as `code.py` on CircuitPython. The LCD shows `ABC`
using right-to-left entry, shifts the display on a write, then shows
`Ready` and a custom glyph. Use `right_to_left()`, `left_to_right()`,
`autoscroll()`, and `set_cursor(column, row)` to change the behavior.

The matrix example writes a different pattern to each panel, dims the far
panel, then briefly blanks it. Device `0` is closest to DIN. Use `row`,
`column`, `pixel`, `brightness` and `sleep` with the optional `device`
argument. The first column is the high bit of a row byte. Restart either
display with `begin()` after a transport error.

### Membrane keypad on Pico

Connect the four keypad rows to GP2–GP5 and the four columns to GP6–GP9.
Check the ribbon order against the kit tutorial. The keypad is a passive
matrix and the Pico supplies the column pull-ups. Copy
[`keypad4x4.py`](../../../bindings/micropython/keypad4x4.py) alongside the
[`python_keypad.py`](python_keypad.py) example on MicroPython. On
CircuitPython, copy the driver to `CIRCUITPY/lib` and the example to
`CIRCUITPY/code.py`.

Tap `5` to see `press 5` and `release 5`. Hold it for half a second to see
one `hold 5` between those events. The default debounce is 20 ms. The
driver scans one low row at a time with the other rows in high impedance.
If the diode-free switch pattern could contain a phantom key, it preserves
the previous debounced state and emits no events. Poll `update()` frequently
to receive the pressed, released and held masks. `labels(mask)` turns a
mask into labels using the configured row-major layout.

### DHT11 on CircuitPython

Connect DATA to GP15, ground to GND, and use a DHT11 module rated for
3.3 V operation with the Pico's 3V3 supply. Where the module requires an
external data pull-up, connect it to 3V3. Install `adafruit_dht.mpy` from
the [CircuitPython bundle](https://circuitpython.org/libraries) for the
running firmware. Copy [`circuitpython_dht11.py`](circuitpython_dht11.py)
to `CIRCUITPY/code.py`. The console prints Celsius and percent relative
humidity. The program waits two seconds before the first read and between
attempts, retries reported frame errors and releases the sensor when it
exits. [CircuitPython DHT reference](https://docs.circuitpython.org/projects/dht/en/latest/api.html)

The automated Python checks use a passive matrix model and a simulated DHT11
library. The Pico programs still need a replay with the wired kit modules.

## Native Uno and classic Nano

The [native Uno kit guide](../../../docs/uno-kit-native.md) has the build
commands, pin maps and calls for each part. Find Pascal and CrispBASIC
programs in the main table. The other tables link ACK C, CrispLogo,
ACK EM BASIC, and Cowgol programs for specific devices.
[Cowgol setup](cowgol-native.md)
