# CrispLib

CrispLib provides reusable code for **circuits and peripherals**, **math and data**, and **checksums and encoding**. Run it in an Arduino sketch, in Brickwright’s wired simulator, or in native firmware and retrocomputer programs.

## Start here

| I want to… | Start here |
| --- | --- |
| Use an **Arduino Uno R3** and a starter-kit part | [Install CrispLib in Arduino IDE](bindings/arduino/README.md), then open **File → Examples → CrispLib**. [Wiring and first programs](examples/circuit/elegoo-uno-kit/README.md) |
| Use **the Uno kit from Pascal or CrispBASIC** | [Native bindings and examples for displays, inputs, motors, sensors and radios](docs/uno-kit-native.md) |
| Try a **wired circuit in Brickwright** | Open **Circuit → Examples**, search for a device, choose the board and language, and run it. [Circuit setup and language calls](docs/circuit-api/README.md) |
| Build **native firmware or a retrocomputer program** | Pick a board in the table below. Its guide gives the pin map, sources and build commands. |
| Use **MicroPython or CircuitPython** | [Pico and CircuitPython starter-kit examples](examples/circuit/elegoo-uno-kit/README.md#python-boards) and [MicroPython Technic examples](examples/circuit/technic/README.md) |
| Call **math, checksum or text routines** | Pick a module in the [software library table](#software-libraries) or start with [CRC-16](docs/crc16.md). |

## Circuit peripheral libraries

### Arduino sketches

Generate the Arduino IDE ZIP from a CrispLib checkout, then choose **Sketch → Include Library → Add .ZIP Library**.

```sh
python3 tools/package-arduino.py CrispLib-uno.zip
```

| Sketch | What it shows |
| --- | --- |
| **KitClock** · **KitImu** | DS1307 clock over I²C. Read QMI8658C accelerometer, gyro and die temperature. |
| **KitAnalog** | Read and calibrate a joystick and the kit thermistor. [Analog guide](docs/circuit-api/analog-kit.md) |
| **KitCalibration** | Estimate lux from a photoresistor and millimeters from the water probe using measured reference points. [Calibration example](docs/circuit-api/analog-kit.md#estimate-light-in-lux-or-water-depth-in-millimeters) |
| **KitSound** | Read the kit microphone's peak-to-peak ADC level, set a software alarm, or use the module's digital comparator. [Sound wiring](docs/circuit-api/sound.md) |
| **KitRgbLed** | Mix three PWM channels and set brightness on common-cathode or common-anode LEDs. [RGB wiring](docs/circuit-api/rgb-led.md) |
| **KitPir** · **KitServo** | Read motion events after PIR warm-up, or move an SG90 by angle or pulse width. [PIR wiring](docs/circuit-api/pir.md) · [SG90 wiring](examples/circuit/elegoo-uno-kit/servo-sg90.md) |
| **KitOutputs** · **KitEeprom** | Sound a buzzer, pulse a relay driver or save an EEPROM byte. [Outputs and EEPROM guide](docs/circuit-api/uno-kit-io.md) |
| **KitTimedOutputs** · **KitEepromBlock** | Run cancellable buzzer and relay actions, or save a bounds-checked record without rewriting unchanged bytes. [Timing and block calls](docs/circuit-api/uno-kit-io.md) |
| **KitInputs** · **KitInfrared** | Read a membrane keypad, count rotary-encoder detents, or decode the supplied NEC remote. |
| **KitLCD** · **KitSevenSegment** | Print on a parallel LCD1602 or refresh a four-digit display through a 74HC595. |
| **KitMotion** | Read DHT11 and HC-SR04, step a 28BYJ-48 through ULN2003, and drive 74HC595 and MAX7219 outputs. |
| **RadioLink** · **KitRfid** | Send a byte between two nRF24L01+ modules or read a classroom tag UID. [Two-Uno motor example](examples/circuit/nrf24/README.md) · [RFID wiring](examples/circuit/elegoo-uno-kit/mfrc522.md) |

[Arduino API and examples](bindings/arduino/README.md) · [ELEGOO kit coverage and remaining gaps](docs/elegoo-uno-starter-kit.md)

### Brickwright and native targets

The native circuit examples use **ACK EM BASIC, CrispBASIC, CrispLogo, Cowgol and ACK Pascal**. The board table refers to firmware exercised in wired simulation. The Arduino sketches use the separate Arduino C++ API above.

| Board | Peripherals and wiring |
| --- | --- |
| **Uno R3 / classic Nano (ATmega328P)** | [GPIO, debounce, LED PWM and L293D](docs/circuit-platforms.md#named-l293d-on-uno-r3-and-classic-nano), [I²C controls](docs/atmega328p-i2c-peripherals.md), [SPI and I²C sensors](docs/atmega328p-spi-sensors.md), [sensor snapshots](docs/atmega328p-sensor-snapshots.md) |
| **Raspberry Pi Pico (RP2040)** | [GPIO, PWM and L293D](docs/pico-gpio-motor.md), [I²C controls](docs/pico-i2c.md), [SPI and I²C sensors](docs/pico-spi-sensors.md), [sensor snapshots](docs/i2c-sensor-snapshots.md), [20×4 LCD](docs/pico-lcd20.md), [BMP280 and servo](docs/pico-bmp-servo.md) |
| **micro:bit V2** | [GPIO, debounce, LED and L293D](docs/microbit-v2-circuit.md), [I²C controls](docs/microbit-v2-i2c-peripherals.md), [SPI and I²C sensors](docs/microbit-v2-spi-sensors.md), [sensor snapshots](docs/microbit-v2-sensor-snapshots.md) |
| **STM32F030F4 / STM32G030C6** | [GPIO, PWM, L293D and servo](docs/stm32f030-gpio-motor.md), [I²C controls](docs/stm32-i2c-peripherals.md), [SPI and I²C sensors](docs/stm32f030-spi-sensors.md), [sensor snapshots](docs/i2c-sensor-snapshots.md#native-stm32-sensor-firmware), [20×4 LCD](docs/stm32-lcd20.md), [SSD1306 OLED](docs/stm32-ssd1306.md) and [SH1106 OLED](docs/stm32-sh1106.md). [G030 board guide](docs/stm32g030-circuit.md) |
| **STC89C52RC (8051)** | [GPIO, debounce, LED and L293D](docs/stc89-circuit.md) |
| **Z80 / CP/M with wired latch** | [L293D](docs/circuit-platforms.md#all-five-languages-on-z80cpm), [I²C controls](docs/z80-i2c-peripherals.md), [SPI and I²C sensors](docs/z80-spi-sensors.md), [sensor snapshots](docs/z80-sensor-snapshots.md) |
| **Eater / G-Pascal 65C02 with W65C22** | [GPIO, PWM and L293D](docs/w65c22-gpio-motor.md), [I²C controls](docs/w65c22-i2c.md), [SPI and I²C sensors](docs/w65c22-spi-sensors.md), [sensor snapshots](docs/i2c-sensor-snapshots.md#native-w65c22-sensor-roms) |

### Find your part

| Device group | Named Circuit APIs |
| --- | --- |
| **Pins, LEDs and motors** | [GPIO and button debounce](docs/circuit-api/gpio.md), [LED PWM](docs/circuit-api/led-pwm.md), [RGB LED](docs/circuit-api/rgb-led.md), [L293D](docs/circuit-api/l293d.md), [servo](docs/circuit-api/servo.md) |
| **I²C controls** | [PCF8574 expander](docs/circuit-api/pcf8574.md), [HD44780 LCD via backpack](docs/circuit-api/hd44780.md), [DS3231 clock](docs/circuit-api/ds3231.md), [MCP4725 DAC](docs/circuit-api/mcp4725.md), [AT24C02 EEPROM](docs/circuit-api/at24c02.md) |
| **SPI and I²C sensors** | [MAX7219 matrix](docs/circuit-api/max7219.md), [MCP3008 ADC](docs/circuit-api/mcp3008.md), [BH1750 light](docs/circuit-api/bh1750.md), [AS5600 angle](docs/circuit-api/as5600.md), [SSD1306 OLED](docs/circuit-api/ssd1306.md) |
| **Sensor snapshots** | [TCS34725 color](docs/circuit-api/tcs34725.md), [INA219 shunt and voltage](docs/circuit-api/ina219.md), [MPU6050 motion](docs/circuit-api/mpu6050.md), [VEML7700 light](docs/circuit-api/veml7700.md), [SGP30 raw gas signals](docs/circuit-api/sgp30.md) |
| **Other displays and sensors** | [SH1106 OLED](docs/circuit-api/sh1106.md), [BMP280 temperature and pressure](docs/circuit-api/bmp280.md), [HC-SR501 PIR](docs/circuit-api/pir.md) |
| **Technic controllers** | [ESP32 UART bridge, isolated handset contacts and direct MicroPython control of Mould King 4.0](examples/circuit/technic/README.md) |

[Copyable Circuit calls by language](docs/circuit-api-examples.md) · [Board adapters and verification](docs/circuit-platforms.md) · [Device qualification matrix](abi/circuit-coverage.json)

## Software libraries

Start with the individual module page for a runnable example. The [SDK catalog](abi/modules) lists the available targets and replays for each module.

| Task | Modules and examples |
| --- | --- |
| **Checksums and bits** | [CRC-16/CCITT-FALSE](docs/crc16.md), [CRC-8/SMBUS](docs/crc8.md), [population count](docs/popcount16.md) |
| **Byte and text encoding** | [Hex decode](docs/hex.md), [hex encode](docs/hex_encode.md), [Base64 decode](docs/base64.md), [Base64 encode](docs/base64_encode.md), [packed BCD decode](docs/bcd_decode.md) |
| **Read data formats** | [JSON tokens](docs/json.md), [INI lookup](docs/ini.md) |
| **Integer and fixed-point math** | [Ceiling division](docs/ceildiv.md), [integer square root](docs/isqrt.md), [greatest common divisor](docs/gcd.md), [Q8.8 multiply](docs/q8.md) |
| **Arrays, randomness and dates** | [Lower-bound search](docs/search.md), [range sort](docs/sort.md), [seeded random numbers](docs/prng.md), [Gregorian calendar](docs/calendar.md) |

The core providers compile as C89. Pascal has independent implementations for the software routines except JSON and INI, which use the C providers. See the [ACK](docs/ack-crc16.md), [Cowgol](docs/cowgol.md), [CrispBASIC and CrispLogo](docs/basic-logo.md), and [offline Brickwright JavaScript and Python](docs/brickwright.md) guides for setup and calls.

For an editable Pascal program, `python3 tools/build-pascal-crc.py standalone.zip` builds the [ACK EM44 checksum example](reports/2026-12-05/pascal-em44-package.md). The [C89-linked version](reports/2026-12-05/pascal-em44-c89-package.md) adds `--provider c89`.

## Project status

[Open work](PLAN.md) · [Completed milestones](HISTORY.md)

## Licensing

Original CrispLib code uses the [MIT license](LICENSE). See the [source inventory and third-party notices](licenses/README.md) for bundled providers and frontend bindings. The former repository is [CrispLibCat](https://github.com/CrispStrobe/CrispLibCat).
