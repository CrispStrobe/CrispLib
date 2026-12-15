# First programs for the ELEGOO UNO R3 starter kit

On an Uno, [install the CrispLib ZIP](../../../bindings/arduino/README.md)
and open `KitClock`, `KitInputs`, `KitLCD` or `KitMotion` from the examples menu. These use discrete
modules. Each row lists one device's wires so you can also try it alone.

| Device | Uno signal wiring | Power and setup |
| --- | --- | --- |
| DS1307 | SDA A4, SCL A5 | 5 V and GND. Use the module's specified backup cell. If an initial read fails or time is invalid, check wiring and set a valid timestamp with `adjust`. |
| HC-SR04 | TRIG D2, ECHO D3 | 5 V and GND. Leave at least 60 ms between measurements. |
| DHT11 | DATA A0 | Use 5 V and GND for the Uno and a pull-up to the module supply if it has none. Give the sensor two seconds before the first read. |
| 74HC595 | SER D8, SHCP D9, STCP D10 | 5 V and GND. Tie OE low and SRCLR high. Run each LED through its own resistor. |
| LCD1602A | RS D12, E D11, LCD D4/D5/D6/D7 to Uno D5/D4/D3/D2. Ground LCD R/W. | 5 V and GND. Connect V0 to the contrast potentiometer wiper and power the backlight per the module markings. Use this sketch separately from `KitMotion`. |
| MAX7219 | DIN D11, CLK D13, CS/LOAD D12 | 5 V and GND. Use a regulated supply suitable for the lit LEDs. |
| 4×4 keypad | Rows D2–D5, columns D6–D9 | The keypad is a passive switch matrix. Check its ribbon pin order against the kit tutorial. |
| Rotary encoder | CLK D10, DT D11 | GND and module supply as marked. The example uses internal pull-ups and leaves the push switch separate. |
| ULN2003 / 28BYJ-48 | IN1 D4 through IN4 D7, in order | Plug the stepper into the ULN2003. Use a regulated supply matched to the motor marking and join its ground to the Uno ground. |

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
- **MAX7219.** `pixel(row, column, on)`, `row(index, byte)`,
  `column(index, byte)`, `clear()`, `brightness(0..15)` and `sleep(enabled)`
  control one matrix. Row and column indices are zero-based, with the most
  significant bit at index 0. If the image is rotated, check how the panel's
  8×8 LED package is oriented.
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

## Python boards

On MicroPython, copy [`uno_kit.py`](../../../bindings/micropython/uno_kit.py)
and [`micropython_pico.py`](micropython_pico.py) to the board. The example uses
the listed Uno numbers as Pico GPIO numbers for ultrasonic, ULN2003 and
74HC595. It uses GP0/GP1 for I²C and GP15 for a 3.3 V DHT11 data line.
On CircuitPython, copy `uno_kit.py` to `CIRCUITPY/lib` and
[`circuitpython_clock.py`](circuitpython_clock.py) to `code.py` for just the
clock example. The other included Python drivers use MicroPython's `machine`.

With a 3.3 V board, level-shift the 5 V HC-SR04 echo and use bidirectional I²C
level shifting for DS1307 modules with 5 V pull-ups. A 74HC595 powered at 5 V
needs input level shifting from a 3.3 V board. A circuit with separate supplies
needs a common ground. [Adafruit HCSR04 wiring](https://learn.adafruit.com/ultrasonic-sonar-distance-sensors/python-circuitpython), [DS1307 datasheet](https://www.analog.com/media/en/technical-documentation/data-sheets/ds1307.pdf)

The Python clock returns `(year, month, day, hour, minute, second, weekday)` and
raises `OSError` on bus errors or `ValueError` on invalid fields. The MicroPython
sonar returns `None` when no distance is available. The included DHT11 sketch
uses MicroPython's standard `dht` module.
