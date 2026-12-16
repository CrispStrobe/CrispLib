# ELEGOO Most Complete UNO R3 starter kit

This inventory uses the March 28, 2025 V2.0 ZIP, its English packing list and
lessons, and the [ELEGOO version selector](https://de.elegoo.com/blogs/arduino-projects/elegoo-uno-r3-project-the-most-complete-starter-kit-tutorial).
It groups the 63 advertised items by the interface learners write code for.
The supplement covers the USB/serial and timer lessons as well as modules.

The kit contains a **DS1307** connection on I²C. The EEPROM lesson uses
**ATmega328P internal EEPROM**, and the LCD1602 is wired in **parallel four-bit mode**.
The archive includes both MPU6050 and QMI8658C tutorials, so identify the chip
on the supplied module. The separate MAX7219 matrix, single-digit display,
and multiplexed four-digit display each require their own wiring and API.
The all-in-one shield carries some of the same devices on shared pins. Its
pin routing depends on the shield, so use the markings and its schematic
when adapting the discrete-module sketches.

## Device coverage and API targets

The **CrispLib now** column includes the new drivers in this branch and names
where a board-independent helper or sketch still needs a hardware adapter.
The **reference capabilities** column describes the behavior to match before
calling a device complete. Functions with different timing, electrical or
chip requirements have their own entries.

| Kit interface | CrispLib now | Reference capabilities to match |
| --- | --- | --- |
| Uno R3, USB serial and timer lessons | Arduino core `Serial`, `millis`, `micros`, and GPIO. CrispLib has narrower board-provider APIs. | Start baud rate, write/read bytes and lines, periodic scheduling, wrap-safe elapsed time. The OS/Arduino core supplies the USB serial transport. |
| Discrete LEDs, RGB LED, pushbuttons, tilt switch | GPIO/PWM/debounce helpers and provider examples. Arduino C++, native ACK Pascal and CrispBASIC, MicroPython and CircuitPython have [RGB color, brightness and polarity](circuit-api/rgb-led.md) for common-anode and common-cathode parts. | `digitalWrite`, `analogWrite`, MicroPython `Pin`/`PWM`, CircuitPython `digitalio`/`pwmio`. Button and tilt workflows use debounce and edge events. |
| Active and passive buzzers | Arduino and native Pascal/CrispBASIC support cooperative timing, polarity for active buzzers and cancellation. The Pico Python example uses hardware PWM for passive notes. [Wiring and examples](circuit-api/uno-kit-io.md) | Queueing and sequencing several notes is application code. |
| Potentiometers, joystick with switch, photoresistor, water-level probe | Analog reads, joystick dead zone, and three-point estimates of light in lux or water depth in mm in Arduino, native Pascal/CrispBASIC and Python. [Wiring and calibration](circuit-api/analog-kit.md) | ADC counts depend on the platform. Record calibration points with the actual divider, probe and liquid. Joystick button events remain open. |
| NTC MF52D 10k/3950 thermistor | Nominal 10k/B3950 divider conversion, either orientation, in portable C, Arduino, native Pascal/CrispBASIC and Python. | Arbitrary thermistor curves and resistor values remain separate calibration work. Match [Adafruit Thermistor](https://docs.circuitpython.org/projects/thermistor/en/latest/api.html). |
| HC-SR501 PIR and sound sensor | Arduino C++, native ACK Pascal and CrispBASIC, MicroPython and CircuitPython expose [PIR warm-up, level and motion events](circuit-api/pir.md) and [sound windows, thresholds and separate DO readback](circuit-api/sound.md). | The microphone reports ADC counts. Set software thresholds and the module comparator on the bench. |
| HC-SR04 | C pulse-to-mm helper, Arduino and MicroPython distance methods and timeout, plus native Pascal and CrispBASIC timing. Arduino also has a trimmed average. | Installed `SR04` offers `Distance`, `DistanceAvg`, `Ping`, `getDistance`. The Python reference exposes cm and timeout. A nonblocking capture option remains open. [Adafruit HCSR04](https://docs.circuitpython.org/projects/hcsr04/en/latest/api.html) |
| DHT11 | C frame validation, Arduino combined read with sample interval, cache and cooperative start/poll, native Pascal and CrispBASIC reads, and [MicroPython and CircuitPython examples](../examples/circuit/elegoo-uno-kit/README.md#dht11-on-circuitpython). | Temperature, humidity, checksum, minimum sampling interval and recoverable errors. Installed `DHT_nonblocking` exposes `measure` without blocking for the entire start pulse. The Arduino pulse capture still occupies a few milliseconds. The CircuitPython example needs a wired Pico replay. [MicroPython DHT](https://docs.micropython.org/en/latest/esp8266/tutorial/dht.html), [Adafruit DHT](https://docs.circuitpython.org/projects/dht/en/latest/api.html) |
| 4×4 membrane keypad | Arduino provides debounced press/release and ambiguous-state suppression. [Native Uno programs](uno-kit-native.md#ack-c-and-crisplogo) and the [MicroPython and CircuitPython driver](../examples/circuit/elegoo-uno-kit/README.md#membrane-keypad-on-pico) also report hold events. | A buffered event queue, the ACK EM BASIC and Cowgol hold routes, and a wired Pico replay remain open. [CircuitPython KeyMatrix](https://docs.circuitpython.org/en/latest/shared-bindings/keypad/index.html) |
| Rotary encoder module with push switch | [Edge capture and switch debounce](../examples/circuit/elegoo-uno-kit/rotary-encoder.md) on native Uno, Arduino and Pico. The existing kit-input programs keep their polling interface. | Physical edge-rate measurements and the ACK EM BASIC and Cowgol capture routes remain open. [CircuitPython rotaryio](https://docs.circuitpython.org/en/latest/shared-bindings/rotaryio/index.html) |
| AX-1838HS receiver and handset | Portable C decoder and Arduino receiver for NEC, extended NEC, and the kit’s button map. | Kit buttons, repeat frames, and raw timing decode are covered. Broader protocols and optional sending remain open. Reference installed `IRremote` and [Adafruit IR guide](https://learn.adafruit.com/ir-sensor/circuitpython). |
| MAX7219 8×8 LED matrix | Arduino, [native Uno](../examples/circuit/elegoo-uno-kit/max7219-chain-native.md), and [MicroPython and CircuitPython](../examples/circuit/elegoo-uno-kit/README.md#lcd1602-and-max7219-on-pico) support row, column, pixel, brightness, clear and sleep per module in a chain. | Scan-limit control, seven-segment digit helpers and text drawing remain open. [LedControl](https://wayoda.github.io/LedControl/pages/software.html), [Adafruit MAX7219](https://docs.circuitpython.org/projects/max7219/en/latest/api.html) |
| 74HC595 output shift register | Arduino and MicroPython whole-byte, one-pin and chained writes. The native Uno binding writes one byte. | With standard OE/SRCLR straps, bulk and per-pin writes and a single latch update for a chain. Additional conveniences are pin objects, selectable bit order and modeled optional OE/SRCLR control. [Adafruit 74HC595](https://docs.circuitpython.org/projects/74hc595/en/latest/api.html) |
| 5161AS one-digit and 5461AS four-digit seven segment | C formatter for one to four digits, Arduino and MicroPython four-digit multiplex drivers, and native Uno Pascal/CrispBASIC bindings. | Signed numbers, a limited text alphabet, decimal points, leading zeros, polarity and brightness. The four-digit driver uses a 74HC595 for segments and explicit digit pins. [SevSeg](https://github.com/DeanIsMe/SevSeg) |
| LCD1602A HD44780 parallel | Arduino, [native Uno](uno-kit-native.md), and [MicroPython and CircuitPython](../examples/circuit/elegoo-uno-kit/README.md#lcd1602-and-max7219-on-pico) expose both entry directions, autoscroll and Home using the six kit signal wires. The PCF8574 driver supports backpack displays. | Alternate geometries for the direct parallel kit binding remain open. [Arduino LiquidCrystal](https://github.com/arduino-libraries/LiquidCrystal), [Adafruit Character LCD](https://docs.circuitpython.org/projects/charlcd/en/latest/api.html) |
| MPU6050 / GY-521 | Existing C and Circuit raw accel/gyro/temperature snapshot, plus basic setup. | Named acceleration and gyro units, scale and filter configuration, bias/calibration, sleep and data-ready; FIFO/DMP depth varies between reference drivers. [Adafruit MPU6050](https://docs.circuitpython.org/projects/mpu6050/en/latest/api.html) |
| QMI8658C IMU variant | C, Arduino, MicroPython and CircuitPython detect the chip and configure ranges, ODR and filters. Native Uno Pascal/CrispBASIC expose raw snapshots. | Hardware-locked accel, gyro and temperature samples. FIFO, watermark, motion detection and calibration APIs remain open. [CircuitPython QMI8658C](https://circuitpython-qmi8658c.readthedocs.io/en/stable/api.html), [SensorLib](https://github.com/lewisxhe/SensorLib/blob/master/src/sensor/imu/qmi8658/SensorQMI8658.hpp) |
| DS1307 real-time clock | Portable C, Arduino, MicroPython and CircuitPython support plus native Uno Pascal/CrispBASIC. Timestamp, 12/24-hour read, oscillator status, RAM and square-wave output. | Matches core `RTClib` operations on the chip and CircuitPython datetime/RAM/SQW use. C and Python retain the weekday the caller sets. RTClib also offers shared date arithmetic and Arduino `DateTime` helpers. [RTClib](https://github.com/adafruit/RTClib/blob/master/src/RTC_DS1307.cpp), [Adafruit DS1307](https://docs.circuitpython.org/projects/ds1307/en/latest/api.html) |
| MFRC522 SPI RFID with kit tags | Portable C and Arduino read Type A tag UIDs (4, 7 or 10 bytes), ATQA, SAK and a family hint. | Tag-memory operations beyond identification remain open. [Arduino MFRC522](https://github.com/miguelbalboa/rfid) |
| SG90 servo | The [SG90 guide](../examples/circuit/elegoo-uno-kit/servo-sg90.md) covers Arduino C++, native C/Pascal/CrispBASIC and MicroPython/CircuitPython, with attach, angle, calibrated pulse limits and detach. CrispLib Circuit has timed pulse examples for the documented boards. | Arduino Servo can coordinate several channels. The native Uno kit provider drives one servo. [Arduino Servo](https://github.com/arduino-libraries/Servo), [Adafruit motor](https://docs.circuitpython.org/projects/motor/en/latest/api.html) |
| L293D, 130 DC motor, fan blade | Existing C and board-provider forward/reverse/coast/brake; kit also uses a transistor for one-direction drive. | Named direction and throttle/speed, PWM duty bounds, coast/brake semantics, initialization with enable off. [Adafruit motor](https://docs.circuitpython.org/projects/motor/en/latest/api.html) |
| 28BYJ-48 and ULN2003 | C half-step phase helper with target, rate, cooperative stepping, stop and release in Arduino, MicroPython, Pascal and CrispBASIC. | Motor output release, bidirectional stepping, relative/absolute moves, ramping and both step styles. The new API operates at constant speed. [AccelStepper](https://github.com/jrv/AccelStepper/blob/master/AccelStepper.h), [Adafruit motor](https://docs.circuitpython.org/projects/motor/en/latest/api.html) |
| SRD-05VDC relay | Arduino, native Pascal/CrispBASIC, MicroPython and CircuitPython support output polarity, inactive startup and cancellable pulses. [Low-voltage wiring](circuit-api/uno-kit-io.md) | Use the kit transistor and flyback diode, a shared ground and the correct external pull resistor. |
| Uno internal EEPROM | Arduino and native Pascal/CrispBASIC support byte and block access, bounds checks, update-on-change and readback verification. [EEPROM block guide](../examples/circuit/elegoo-uno-kit/eeprom-block.md) | Use byte records for an explicit layout. Persistent formats and recovery after interruption are application concerns. [Arduino EEPROM](https://docs.arduino.cc/learn/built-in-libraries/eeprom/) |
| Power, breadboards, cables and discrete electronics | Wiring/lesson material. | Uno clone, power module, breadboard, proto/all-in-one shield, adapters, USB and jumper leads, resistors, rectifier, ceramic/electrolytic capacitors, PN2222/S8050 transistors, battery and clip have no software driver of their own. Document polarity, voltage, and the interfaces they serve. |

## Language and verification status

| Kit workflow | What you can run today |
| --- | --- |
| **Arduino Uno R3** | [Installable package with examples](../bindings/arduino/README.md). Includes clock, IMU, keypad, rotary encoder, LCD, LED matrix, RGB LED, four-digit display, shift register, ultrasonic, DHT11, PIR, stepper, SG90, IR, RFID, nRF24L01+, joystick, thermistor, light, water, sound, buzzers, relay and internal EEPROM. |
| **Pascal and CrispBASIC on Uno R3 / classic Nano** | [Native kit bindings](uno-kit-native.md) for DS1307, QMI8658C, 74HC595, seven-segment, NEC, MFRC522, parallel LCD1602, DHT11, HC-SR04, HC-SR501, RGB LED, keypad, encoder, stepper, SG90, nRF24L01+, analog ADC/calibration, sound windows, buzzers, relay and internal EEPROM. Both languages have firmware replays for the key device workflows. |
| **MicroPython on Pico** | [Python examples](../examples/circuit/elegoo-uno-kit/README.md#python-boards) for DS1307, QMI8658C, HC-SR04, HC-SR501, RGB LED, 74HC595, 28BYJ-48, SG90, seven-segment, analog kit, light, water, sound and the 4×4 keypad. The climate example uses MicroPython's DHT11 module. |
| **CircuitPython** | [Python examples](../examples/circuit/elegoo-uno-kit/README.md#python-boards) for DS1307, QMI8658C, HC-SR501, RGB LED, SG90, joystick, thermistor, light, water, sound, DHT11 and the 4×4 keypad. |

## Wider references and the next inventory boundary

The installed Arduino libraries that directly match the kit are `DHT_nonblocking`,
`HC-SR04`, `IRremote`, `Keypad` and `MFRC522`. `Adafruit_BusIO` and
`Adafruit_GFX_Library` are infrastructure and ergonomics references. The other
installed groups represent distinct follow-up hardware or services:

- Displays and touch: SSD1306/SH110X, ILI9341, STMPE610, TSC2007, resistive
  touch, plus SSD1306Ascii, U8g2 and U8glib. SSD1306 and SH1106 already have
  CrispLib drivers with more limited drawing APIs.
- Temperature and radio: DallasTemperature/OneWire (DS18B20), RF24
  (nRF24L01+), and TEA5767 FM. The CrispLib nRF24L01+ driver supports fixed and
  variable lengths, auto-ACK and configurable retries through Arduino,
  ACK C, ACK Pascal, CrispBASIC, CrispLogo and MicroPython. These drivers also
  expose six receive pipes, per-packet NO_ACK, ACK payloads and radio settings.
  [RF24 comparison](../examples/circuit/nrf24/README.md#rf24-148-compatibility)
- Audio and location: DFPlayer Mini, TinyGPSPlus, arduino-audio-tools,
  arduino-espeak-ng. The POSIX filesystem library is a software interface.
- Adafruit IO contributes network transport, feed save/read, subscriptions,
  connection status, and reconnect behavior. It belongs in a network-capable
  board layer. [Adafruit IO Arduino](https://github.com/adafruit/Adafruit_IO_Arduino)

The [Adafruit driver bundle](https://github.com/adafruit/Adafruit_CircuitPython_Bundle/blob/main/.gitmodules)
provides DS1307, DHT, HCSR04, MAX7219, 74HC595, CharLCD, MPU6050, IRRemote,
Motor, Debouncer and Thermistor references. The [community bundle](https://github.com/adafruit/CircuitPython_Community_Bundle/blob/main/.gitmodules)
includes QMI8658C and nRF24L01 examples. The [Learning System guides](https://github.com/adafruit/Adafruit_Learning_System_Guides)
provide the documentation model used here: install steps, device-specific wiring,
a short first program, output and troubleshooting.

For kit parity, each row needs the actual kit wiring and a first runnable
program, library-level operations with explicit units and errors, a matching
portable C API or board adapter, and Python examples where the board and
runtime support the device. Advanced features need their own documented
capability and verification. The rows above remain open wherever they name a gap.
