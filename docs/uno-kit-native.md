# ELEGOO Uno kit in Pascal and CrispBASIC

These programs target an **Arduino Uno R3 or classic 16 MHz Nano**. Use the
[kit wiring guide](../examples/circuit/elegoo-uno-kit/README.md) for the DS1307,
QMI8658C, 5461AS, LCD, motion and input parts. Both languages link the same
integer AVR providers. The software I²C bus uses A4/A5. Timer 1 runs at 2 MHz.
Use the pin map for your example, since the devices reuse pins.

| Part | CrispBASIC | ACK Pascal | Pascal profile |
| --- | --- | --- | --- |
| **5461AS** | [Show 1.23](../examples/circuit/atmega328p/uno-kit.bas) | [Show 1.23](../examples/circuit/atmega328p/uno-kit.p) | `core` |
| **QMI8658C** | [Print accelerometer X bytes](../examples/circuit/atmega328p/uno-kit-imu.bas) | [Print accelerometer X bytes](../examples/circuit/atmega328p/uno-kit-imu.p) | `core` |
| **DS1307** | [Print the clock](../examples/circuit/atmega328p/uno-kit-clock.bas) | [Print the clock](../examples/circuit/atmega328p/uno-kit-clock.p) | `core` |
| **LCD1602** | [Print two lines](../examples/circuit/atmega328p/uno-kit-lcd.bas) | [Print two lines](../examples/circuit/atmega328p/uno-kit-lcd.p) | `controls` |
| **28BYJ-48 + ULN2003** | [Move forward and reverse](../examples/circuit/atmega328p/uno-kit-stepper.bas) | [Move forward and reverse](../examples/circuit/atmega328p/uno-kit-stepper.p) | `controls` |
| **4×4 keypad and rotary encoder** | [Read keys, turns and switch](../examples/circuit/atmega328p/uno-kit-inputs.bas) | [Read keys, turns and switch](../examples/circuit/atmega328p/uno-kit-inputs.p) | `controls` |
| **DHT11 and HC-SR04** | [Read temperature, humidity and range](../examples/circuit/atmega328p/uno-kit-sensing.bas) | [Read temperature, humidity and range](../examples/circuit/atmega328p/uno-kit-sensing.p) | `sensing` |
| **Analog kit** | [Read joystick, thermistor and switch](../examples/circuit/atmega328p/uno-kit-analog.bas) | [Read joystick, thermistor and switch](../examples/circuit/atmega328p/uno-kit-analog.p) | `analog` |
| **Active/passive buzzer and relay** | [Pulse and tone demo](../examples/circuit/atmega328p/uno-kit-signals.bas) | [Pulse and tone demo](../examples/circuit/atmega328p/uno-kit-signals.p) | `signals` |
| **Internal EEPROM** | [Update and read a byte](../examples/circuit/atmega328p/uno-kit-eeprom.bas) | [Update and read a byte](../examples/circuit/atmega328p/uno-kit-eeprom.p) | `eeprom` |
| **NEC infrared receiver** | [Decode the kit handset](../examples/circuit/atmega328p/uno-kit-infrared.bas) | [Decode the kit handset](../examples/circuit/atmega328p/uno-kit-infrared.p) | `infrared` |
| **MFRC522** | [Print kit tag IDs](../examples/circuit/atmega328p/uno-kit-rfid.bas) | [Print kit tag IDs](../examples/circuit/atmega328p/uno-kit-rfid.p) | `rfid` |
| **nRF24L01+** | [Send](../examples/circuit/atmega328p/uno-kit-nrf24-send.bas) and [receive](../examples/circuit/atmega328p/uno-kit-nrf24-receive.bas) | [Send](../examples/circuit/atmega328p/uno-kit-nrf24-send.p) and [receive](../examples/circuit/atmega328p/uno-kit-nrf24-receive.p) | `nrf24` |

## Build and run

From the CrispLib checkout, set `CRISPBASIC` to the CrispBASIC CLI. Install
`avr-gcc` and `avr-objcopy`. The build script accepts any of the `.bas`
programs above and writes the generated C, ELF and HEX into the chosen directory.

```sh
CRISPBASIC=/path/to/crispbasic tools/build-uno-kit-basic.sh \
  examples/circuit/atmega328p/uno-kit.bas /tmp/crisp-display-basic
```

For Pascal, use the AVR backend and EM22 frontend from the same ACK revision
used by the [native AVR sensor firmware](atmega328p-sensor-snapshots.md).
The verified AVR backend was ACK revision `133377403cb63bae6b4adc21b988fb3e95ce3311`.
`ACK_AVR_OBJ` points to the ACK build tree with its staging directory and
`ACK_AVR_SOURCE` points to the matching checkout.

```sh
ACK_AVR_OBJ=/path/to/ack-build ACK_AVR_SOURCE=/path/to/ack \
  tools/build-uno-kit-pascal.sh examples/circuit/atmega328p/uno-kit.p /tmp/crisp-display-pascal
```

For Pascal, append the profile from the example table. The default is `core`.
Each profile links the drivers that fit that example in Uno flash. For example:

```sh
ACK_AVR_OBJ=/path/to/ack-build ACK_AVR_SOURCE=/path/to/ack \
  tools/build-uno-kit-pascal.sh examples/circuit/atmega328p/uno-kit-rfid.p /tmp/crisp-rfid-pascal rfid
```

Upload the HEX using the Uno or classic Nano board profile. The sensor, input,
IR and radio programs report over USB serial at **9600 baud**. The LCD and
stepper examples are standalone.

| Wiring or timing detail | What to use |
| --- | --- |
| Parallel LCD1602 | RS D12, E D11. LCD D4/D5/D6/D7 go to Uno D5/D4/D3/D2. Ground LCD R/W. |
| 28BYJ-48 stepper | ULN2003 IN1 through IN4 go to D4–D7 in order. Power the motor through ULN2003 with a shared ground. |
| Keypad and encoder | Rows D2–D5, columns D6–D9. Encoder CLK D10, DT D11 and active-low switch D12. The serial output gives the key's ASCII value, signed detent position, and switch `1` pressed or `0` released. |
| DHT11 and HC-SR04 | DHT11 data D7 with a pull-up to its supply. HC-SR04 TRIG D2 and ECHO D3. Leave at least two seconds between DHT11 reads and 60 ms between pings. |
| Joystick and thermistor | VRx A0, VRy A1, switch D2. The thermistor goes from 5 V to A2, with a 10k resistor from A2 to ground. See the [analog guide](circuit-api/analog-kit.md). |
| Buzzers, relay and EEPROM | Active buzzer D6, passive D5, relay driver D8. EEPROM is internal. See the [outputs and EEPROM guide](circuit-api/uno-kit-io.md). |
| NEC infrared | Use the kit lesson D11 wire and poll continuously. See the [IR guide](circuit-api/ir-nec.md). |
| MFRC522 | D10 select, D9 reset and D11–D13 SPI with level translation. See the [RFID guide](../examples/circuit/elegoo-uno-kit/mfrc522.md). |
| nRF24L01+ | D9 CE, D10 CSN and D11–D13 SPI. Use a regulated 3.3 V radio supply. Both examples use channel 76 and the default address and send a single byte with value 14. See the [nRF24L01+ wiring guide](../examples/circuit/nrf24/README.md). |

## Calls

Use `FNCircuit` before each name in CrispBASIC and `Cl` in ACK Pascal.
See the [CrispBASIC signature manifest](../bindings/circuit/uno-kit-native.json)
and [ACK Pascal declarations](../bindings/circuit/uno-kit-native.p.inc).

| Device | Calls and values |
| --- | --- |
| **QMI8658C** | `Qmi8658cBegin(0)` detects the address. `Qmi8658cConfigure` takes address, range in g, range in degrees/s, ODR code `0..8`, and separate LPF modes `0..4`. `Qmi8658cSample` returns `1` for new data, `0` while waiting, or a negative error. `Qmi8658cByte(field, high)` reads fields `0..2` accel X/Y/Z, `3..5` gyro X/Y/Z and `6` die temperature. Use `high=0` for the low byte. `Qmi8658cEnd` stops both sensors. |
| **DS1307** | `Ds1307Set(2026, 12, 15, 12, 0, 0)` sets the calendar and starts the oscillator. `Ds1307Running` returns `1` or `0`. `Ds1307Read` reads a snapshot and `Ds1307Field(0..6)` yields second, minute, hour, weekday, day, month, year since 2000. Weekdays use Sunday `1`. `Ds1307RamRead(offset)` and `Ds1307RamWrite(offset, byte)` access offsets `0..55`. `Ds1307SquareWave(mode)` accepts `0`, `128`, or `16..19`. |
| **74HC595** | `Shift595Begin` configures output pins. `Shift595Write(byte)` writes one byte. Use this pair on a standalone shift register. |
| **5461AS** | `SevenSegmentBegin(0, 1)` selects active-high common-cathode switches. `SevenSegmentNumber(123, 2, 0)` gives `1.23`. `SevenSegmentPattern(digit, byte)` accepts a raw pattern for a digit at index `0..3`. `SevenSegmentBrightness(0..100)` changes duty. Call `SevenSegmentRefresh` continuously. `SevenSegmentClear` blanks it. |
| **Analog kit** | `AnalogBegin` selects AVcc. `AnalogRead(channel)` returns raw 0–1023 for ADC0–ADC5 (A0–A5), `-1` for invalid setup/channel or `-2` for a stalled conversion. `AnalogScale(raw, zero, full)` gives 0–1000, and `AnalogAxis(raw, low, center, high, dead_zone)` gives −1000 to +1000. `AnalogTemperature(raw, high_side)` gives tenths of °C for the nominal kit thermistor. All three return `-32768` for invalid input. `AnalogSwitchBegin(pin, pullup)` configures one D2–D13 input; `AnalogSwitchLevel` reads 0 or 1. |
| **Buzzer and relay** | `BuzzerBegin(pin, active_high)`, `BuzzerSet(0 or 1)`, `BuzzerTone(frequency, milliseconds)` and `BuzzerSilence`. `RelayBegin(pin, active_high)`, `RelaySet(0 or 1)` and `RelayPulse(milliseconds)`. Timed calls block and return the pin to its inactive level. |
| **Internal EEPROM** | `UnoEepromLength` returns 1024. `UnoEepromRead(address)` reads a byte. `UnoEepromUpdate(address, byte)` skips unchanged values, verifies changes and returns `0` when unchanged or `1` when programmed. |
| **NEC infrared** | `IrNecBegin(pin)` enables foreground capture on D2–D13. `IrNecPoll` returns `1` for a frame, `2` for a resolved repeat, `0` while waiting, or a negative status. Read `IrNecAddressByte(0 or 1)`, `IrNecCommand` and `IrNecExtended` after a positive result. `IrNecEnd` stops capture. Use D11 for the kit example. |
| **MFRC522** | `Mfrc522Begin` initializes the reader and `Mfrc522Version` reads its revision. `Mfrc522Poll` returns `1` for a new tag, `0` for a quiet field or a negative error. After a tag, use `Mfrc522UidLength`, `Mfrc522UidByte(index)`, `Mfrc522AtqaByte(index)`, `Mfrc522Sak` and `Mfrc522Type`. This API reads Type A tag identifiers. |
| **LCD1602** | `ParallelLcdBegin` initializes the 16×2 display. `ParallelLcdCursor(column, row)` uses zero-based coordinates, `ParallelLcdText` writes counted text, `ParallelLcdPut` writes one character, and `ParallelLcdClear` clears. The Pascal example declares `ParallelLcdText` with a packed array reference and length. |
| **Stepper** | `StepperBegin(rate)` starts at logical position zero. Use `StepperMoveTo(position)` and call `StepperRun` frequently while `StepperMoving` is true. Rate is 1–1000 half-steps per second. Run returns `1` for an advance or `0` while waiting. `StepperStop` holds the coils, `StepperRelease` turns them off, and `StepperPosition` reads the logical position. |
| **Keypad and encoder** | `KeypadBegin(ms)` sets debounce; `KeypadScan` returns `1` on a change. `KeypadState(index)` returns `0` up, `1` down, `2` just pressed or `3` just released, indexed row first. `KeypadChar(index)` returns the kit layout character as ASCII. `EncoderBegin(edges)` accepts 1, 2 or 4 edges per detent. `EncoderPoll` returns `-1`, `0` or `1` for direction and `-2` if not set up. Read `EncoderPosition` and `EncoderButton` after polling. |
| **DHT11 and HC-SR04** | After `Dht11Begin(pin)`, `Dht11Read` returns `0` or an error. Read `Dht11Temperature` in signed tenths of °C and `Dht11Humidity` in tenths of % RH only after success. `Hcsr04Begin(trigger, echo)` selects pins. `Hcsr04Millimeters` returns 20–4000 mm or an error. `-1` means configuration, `-2` timeout, `-3` out of range, `-4` bad DHT11 checksum. |
| **nRF24L01+** | `Nrf24Begin(channel)` sets up one byte with the default address. For other packets, stage five address bytes with `Nrf24AddressByte(index, byte)`, then call `Nrf24Configure(channel, size)` for 1–32 bytes. `Nrf24Listen(1)` enables RX. Send one byte with `Nrf24Send`; for longer packets call `Nrf24Write(index, byte)` then `Nrf24Transmit`. `Nrf24Poll` returns `1` for a packet, `0` when the FIFO is empty or a negative error. `Nrf24Byte(index)` reads the packet until the next poll. Transmission uses fixed-size packets at 1 Mbps without automatic acknowledgement. |

A successful write or setup returns `0`. A read of a field or RAM byte
returns its value or a negative error. `KitWait(ms)` is convenient in a
sensor-only loop. Skip blocking waits and serial printing in display refresh
loops to keep the display steady.

## Verify on a development machine

| Example | What the replay checks |
| --- | --- |
| **5461AS** | Both firmware builds show `1.23`, with blanking between digit selects and about 70% on-time. |
| **DS1307** | Both builds read time over A4/A5 and print `12:34:56` from the I²C fixture. |
| **QMI8658C** | Both builds configure the sensor, lock the sample, read all 14 data bytes and print `52 / 18` for acceleration X. The replay also tests the second address after a NACK at `0x6A`. |
| **NEC infrared** | Both builds decode a standard button, its hold repeat, and an extended frame, and reject a corrupt frame and stale repeat in simavr. |
| **MFRC522** | Both builds send the expected SPI commands and print a fixture UID and SAK. |
| **Analog kit** | Both builds select A0/A1/A2, report the raw readings, apply the joystick dead zone, convert the thermistor to 25.0 °C and read the active-low D2 switch. |
| **Buzzers and relay** | Both builds produce the timed beep, passive tone and relay pulse, then return the outputs to inactive. |
| **Internal EEPROM** | Both builds preserve data across reboot, skip repeat programming and return distinct timeout and readback errors. |
| **LCD, stepper, keypad and encoder** | Both builds show the two expected LCD lines, produce eight half-steps in each direction and release the coils. Input replay checks contact bounce, keypad ghost rejection, both directions and the switch. |
| **DHT11 and HC-SR04** | Both builds read scripted sensor pulses and report timeout, checksum and range failures. |
| **nRF24L01+** | Both sender and receiver builds configure a scripted SPI radio. Separate replays check transmission and reception of fixture data. The replay checks address, length, CE and interrupt clearing. |

The repository has replay tools for [display output](../tools/test-uno-kit-display-avr.mjs),
[I²C traffic](../tools/test-uno-kit-i2c-avr.mjs), [IR receive](../tests/uno-kit-infrared-native.c),
[RFID SPI traffic](../tests/replay-uno-kit-rfid.mjs), [LCD and controls GPIO](../tools/test-uno-kit-gpio-avr.mjs),
[DHT11 and HC-SR04 pulses](../tests/uno-kit-sensing-native.c),
[analog ADC](../tools/test-uno-kit-analog-avr.mjs), [buzzers and relay](../tests/uno-kit-signals-native.c),
[EEPROM](../tests/replay-uno-kit-eeprom.mjs),
and [nRF24L01+ SPI and CE](../tests/replay-uno-kit-nrf24.mjs).
The JavaScript tools print their invocation with no arguments. The IR, sensor and buzzer tests
use `simavr` and `libelf`, and takes the path to one HEX file. These are GPIO and bus fixtures. Physical kit verification remains open.
