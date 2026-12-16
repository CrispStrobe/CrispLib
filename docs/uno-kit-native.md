# Native ELEGOO Uno kit programs

These programs target an **Arduino Uno R3 or classic 16 MHz Nano**. Use the
[kit wiring guide](../examples/circuit/elegoo-uno-kit/README.md) for the DS1307,
QMI8658C, 5461AS, LCD, motion and input parts. The native examples for a
device share the same AVR provider. Software I²C uses A4/A5. Timer 1 runs at 2 MHz.
Use the pin map for your example, since the devices reuse pins.

| Part | CrispBASIC | ACK Pascal | Pascal profile |
| --- | --- | --- | --- |
| **5461AS** | [Show 1.23](../examples/circuit/atmega328p/uno-kit.bas) | [Show 1.23](../examples/circuit/atmega328p/uno-kit.p) | `core` |
| **QMI8658C** | [Print accelerometer X bytes](../examples/circuit/atmega328p/uno-kit-imu.bas) | [Print accelerometer X bytes](../examples/circuit/atmega328p/uno-kit-imu.p) | `core` |
| **DS1307** | [Print the clock](../examples/circuit/atmega328p/uno-kit-clock.bas) | [Print the clock](../examples/circuit/atmega328p/uno-kit-clock.p) | `core` |
| **LCD1602** | [Print two lines](../examples/circuit/atmega328p/uno-kit-lcd.bas) | [Print two lines](../examples/circuit/atmega328p/uno-kit-lcd.p) | `controls` |
| **LCD1602 entry modes** | [Direction and autoscroll](../examples/circuit/atmega328p/uno-kit-lcd-entry.bas) | [Direction and autoscroll](../examples/circuit/atmega328p/uno-kit-lcd-entry.p) | `controls` |
| **MAX7219 matrix chain** | [Select and update two panels](../examples/circuit/atmega328p/uno-kit-max7219-chain.bas) | [Select and update two panels](../examples/circuit/atmega328p/uno-kit-max7219-chain.p) | `max7219` |
| **28BYJ-48 + ULN2003** | [Move forward and reverse](../examples/circuit/atmega328p/uno-kit-stepper.bas) | [Move forward and reverse](../examples/circuit/atmega328p/uno-kit-stepper.p) | `controls` |
| **4×4 keypad and rotary encoder** | [Read keys, hold events, turns and switch](../examples/circuit/atmega328p/uno-kit-inputs.bas) | [Read keys, hold events, turns and switch](../examples/circuit/atmega328p/uno-kit-inputs.p) | `controls` |
| **Rotary encoder edge capture** | [Count edges during foreground waits](../examples/circuit/atmega328p/uno-kit-encoder-capture.bas) | [Count edges during foreground waits](../examples/circuit/atmega328p/uno-kit-encoder-capture.p) | `encoder` |
| **DHT11 and HC-SR04** | [Read temperature, humidity and range](../examples/circuit/atmega328p/uno-kit-sensing.bas) | [Read temperature, humidity and range](../examples/circuit/atmega328p/uno-kit-sensing.p) | `sensing` |
| **Analog kit** | [Read joystick, thermistor and switch](../examples/circuit/atmega328p/uno-kit-analog.bas) | [Read joystick, thermistor and switch](../examples/circuit/atmega328p/uno-kit-analog.p) | `analog` |
| **Photoresistor and water probe** | [Read raw and calibrated values](../examples/circuit/atmega328p/uno-kit-calibration.bas) | [Read raw and calibrated values](../examples/circuit/atmega328p/uno-kit-calibration.p) | `analog` |
| **Sound module** | [Report windows and thresholds](../examples/circuit/atmega328p/uno-kit-sound.bas) | [Report windows and thresholds](../examples/circuit/atmega328p/uno-kit-sound.p) | `sound` |
| **RGB LED** | [Mix colors and change brightness](../examples/circuit/atmega328p/uno-kit-rgb.bas) | [Mix colors and change brightness](../examples/circuit/atmega328p/uno-kit-rgb.p) | `rgb` |
| **HC-SR501 PIR** | [Report motion events](../examples/circuit/atmega328p/uno-kit-pir.bas) | [Report motion events](../examples/circuit/atmega328p/uno-kit-pir.p) | `pir` |
| **SG90 servo** | [Move and detach](../examples/circuit/atmega328p/uno-kit-servo.bas) | [Move and detach](../examples/circuit/atmega328p/uno-kit-servo.p) | `servo` |
| **Active/passive buzzer and relay** | [Pulse and tone demo](../examples/circuit/atmega328p/uno-kit-signals.bas) | [Pulse and tone demo](../examples/circuit/atmega328p/uno-kit-signals.p) | `signals` |
| **Cooperative buzzer and relay** | [Schedule, poll and cancel](../examples/circuit/atmega328p/uno-kit-cooperative-signals.bas) | [Schedule, poll and cancel](../examples/circuit/atmega328p/uno-kit-cooperative-signals.p) | `signals` |
| **Internal EEPROM** | [Update and read a byte](../examples/circuit/atmega328p/uno-kit-eeprom.bas) | [Update and read a byte](../examples/circuit/atmega328p/uno-kit-eeprom.p) | `eeprom` |
| **Internal EEPROM block** | [Save and reload a record](../examples/circuit/atmega328p/uno-kit-eeprom-block.bas) | [Save and reload a record](../examples/circuit/atmega328p/uno-kit-eeprom-block.p) | `eeprom` |
| **NEC infrared receiver** | [Decode the kit handset](../examples/circuit/atmega328p/uno-kit-infrared.bas) | [Decode the kit handset](../examples/circuit/atmega328p/uno-kit-infrared.p) | `infrared` |
| **NEC infrared sender** | [Send a command and repeat](../examples/circuit/atmega328p/uno-kit-infrared-send.bas) | [Send a command and repeat](../examples/circuit/atmega328p/uno-kit-infrared-send.p) | `infrared-tx` |
| **MFRC522** | [Print kit tag IDs](../examples/circuit/atmega328p/uno-kit-rfid.bas) | [Print kit tag IDs](../examples/circuit/atmega328p/uno-kit-rfid.p) | `rfid` |
| **nRF24L01+** | [Send](../examples/circuit/atmega328p/uno-kit-nrf24-send.bas) and [receive](../examples/circuit/atmega328p/uno-kit-nrf24-receive.bas) | [Send](../examples/circuit/atmega328p/uno-kit-nrf24-send.p) and [receive](../examples/circuit/atmega328p/uno-kit-nrf24-receive.p) | `nrf24` |
| **nRF24L01+ network** | Use `Nrf24OpenPipe` and `Nrf24NetworkAck` to receive on several addresses, queue ACK data and send without ACK on individual packets. Select ACK profile `nrf24-network` for this example. [Programs and replay](../examples/circuit/nrf24/README.md#exchange-acknowledged-packets-across-native-uno-receive-pipes) |
| **nRF24L01+ TX queue** | Stage up to three packets with `Nrf24Queue`, start a drain with `Nrf24StartTx`, and poll `Nrf24TxStatus`. Select ACK profile `nrf24-queue` for the queue example. [Senders and replay](../examples/circuit/nrf24/README.md#queue-and-retry-a-batch) |
| **nRF24L01+ variable lengths** | [Receive](../examples/circuit/atmega328p/uno-kit-nrf24-packets-receive.bas) | [Send](../examples/circuit/atmega328p/uno-kit-nrf24-packets-send.p) | `nrf24` |

## Build and run

From the CrispLib checkout, set `CRISPBASIC` to the CrispBASIC CLI. Install
`avr-gcc` and `avr-objcopy`. The build script accepts any of the `.bas`
programs above and writes the generated C, ELF and HEX into the chosen directory.

```sh
CRISPBASIC=/path/to/crispbasic tools/build-uno-kit-basic.sh \
  examples/circuit/atmega328p/uno-kit.bas /tmp/crisp-display-basic
```

For Pascal, use the AVR backend and a compatible EM22 frontend. The AVR
backend was ACK revision `133377403cb63bae6b4adc21b988fb3e95ce3311`, also used
by the [native AVR sensor firmware](atmega328p-sensor-snapshots.md).
`ACK_AVR_OBJ` points to the staged tools and `ACK_AVR_SOURCE` to the matching
AVR backend checkout. The RGB and PIR replays used the EM22 frontend tools
from revision `891e676b8a97a133aae49a0d0fa030cb2c0bb7a4`. The SG90 replay
used the same tool pair.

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

For CrispBASIC edge capture, pass `encoder` as the third argument to
`build-uno-kit-basic.sh`. This selects the PCINT0 handler. Ordinary kit
builds keep the foreground-only encoder API.

Upload the HEX using the Uno or classic Nano board profile. The sensor, input,
IR and radio programs report over USB serial at **9600 baud**. The LCD and
stepper examples are standalone.

### ACK C and CrispLogo

Use `tools/build-uno-kit-ack.sh PROGRAM.c OUTPUT_DIRECTORY PROFILE` with the
same ACK staging as Pascal. This compiles C through EM22 and lowers it to
native AVR code. For CrispLogo use
`LOGOC=/path/to/logoc tools/build-uno-kit-logo.sh PROGRAM.lgo OUTPUT_DIRECTORY PROFILE`
with the Circuit-enabled compact C89 compiler and avr-gcc.

| Part | ACK C | CrispLogo | Profile |
| --- | --- | --- | --- |
| LCD1602 entry modes | [C source](../examples/circuit/atmega328p/uno-kit-lcd-entry.c) | [Logo source](../examples/circuit/atmega328p/uno-kit-lcd-entry.lgo) | `controls` |
| MAX7219 chain | [C source](../examples/circuit/atmega328p/uno-kit-max7219-chain.c) | [Logo source](../examples/circuit/atmega328p/uno-kit-max7219-chain.lgo) | `max7219` |
| Keypad hold events | [C source](../examples/circuit/atmega328p/uno-kit-inputs-hold.c) | [Logo source](../examples/circuit/atmega328p/uno-kit-inputs-hold.lgo) | `controls` |
| Rotary encoder edge capture | [C source](../examples/circuit/atmega328p/uno-kit-encoder-capture.c) | [Logo source](../examples/circuit/atmega328p/uno-kit-encoder-capture.lgo) | `encoder` |
| Light and water calibration | [C source](../examples/circuit/atmega328p/uno-kit-calibration.c) | [Logo source](../examples/circuit/atmega328p/uno-kit-calibration.lgo) | `analog` |
| nRF24L01+ acknowledged link | [C sender](../examples/circuit/atmega328p/uno-kit-nrf24-send.c) | [Logo receiver](../examples/circuit/atmega328p/uno-kit-nrf24-receive.lgo) | `nrf24` |
| nRF24L01+ variable lengths | [C sender](../examples/circuit/atmega328p/uno-kit-nrf24-packets-send.c) | [Logo receiver](../examples/circuit/atmega328p/uno-kit-nrf24-packets-receive.lgo) | `nrf24` |
| NEC infrared send | [C sender](../examples/circuit/atmega328p/uno-kit-infrared-send.c) | [Logo sender](../examples/circuit/atmega328p/uno-kit-infrared-send.lgo) | `infrared-tx` |
| Sound module | [C source](../examples/circuit/atmega328p/uno-kit-sound.c) | [Logo source](../examples/circuit/atmega328p/uno-kit-sound.lgo) | ACK C `sound`, CrispLogo `analog` |

The Logo `analog` profile uses `clcircuit` services 120–134. For calibration,
set the first two ADC/reference pairs with service 124, then provide the
sensor selector (0 light, 1 water), third ADC count and third reference
value to service 125. Services 126 and 127 apply the stored curves. For sound,
services 129 and 130 set the inputs and thresholds. Services 131–134 read
the event, peak, alarm and digital comparator. The examples show the calls
and serial output sequence.

### ACK EM BASIC and Cowgol

| Workflow | ACK EM BASIC | ACK profile | Cowgol | Cowgol profile |
| --- | --- | --- | --- | --- |
| LCD1602 direction and autoscroll | [BASIC source](../examples/circuit/atmega328p/uno-kit-lcd-entry-ack.bas) | `lcd` | [Cowgol source](../examples/circuit/atmega328p/uno-kit-lcd-entry.cow) | `controls` |
| MAX7219 matrix chain | [BASIC source](../examples/circuit/atmega328p/uno-kit-max7219-chain-ack.bas) | `max7219` | [Cowgol source](../examples/circuit/atmega328p/uno-kit-max7219-chain.cow) | `max7219` |
| Keypad hold events | [BASIC source](../examples/circuit/atmega328p/uno-kit-inputs-hold-ack.bas) | `keypad` | [Cowgol source](../examples/circuit/atmega328p/uno-kit-inputs-hold.cow) | `controls` |
| Rotary encoder edge capture | [BASIC source](../examples/circuit/atmega328p/uno-kit-encoder-capture-ack.bas) | `encoder` | [Cowgol source](../examples/circuit/atmega328p/uno-kit-encoder-capture.cow) | `encoder` |

Use the same pinned ACK staging as Pascal, including the `em_bem` BASIC
frontend. The `-ack.bas` files use integer variables passed by reference
through `CALL`. The Cowgol examples use the embedded-console C generator and
AVR GCC. Set `COWGOL_SOURCE` to the companion Cowgol checkout.

```sh
tools/build-uno-kit-ack-basic.sh examples/circuit/atmega328p/uno-kit-lcd-entry-ack.bas out/lcd-ack-basic lcd
tools/build-uno-kit-cowgol.sh examples/circuit/atmega328p/uno-kit-lcd-entry.cow out/lcd-cowgol controls
```

The ACK BASIC images use a small console startup and kit UART reporting.
The [verification section](#verify-on-a-development-machine) records the
image sizes. The [Cowgol guide](../examples/circuit/elegoo-uno-kit/cowgol-native.md)
shows the binding imports and tool cache setup.

ACK BASIC calls take integer variables and put the result in the final
variable. For example, assign `EDGES%=4`, then use
`CALL clbencoderbegin(EDGES%,RESULT%)`. The examples use
`clbkitreport(KIND%,VALUE%,RESULT%)` for integer text over the kit UART.

## Wire the circuit

| Wiring or timing detail | What to use |
| --- | --- |
| Parallel LCD1602 | RS D12, E D11. LCD D4/D5/D6/D7 go to Uno D5/D4/D3/D2. Ground LCD R/W. |
| MAX7219 chain | DIN D11, CLK D13, LOAD D10. DOUT of the first matrix connects to DIN of the next. Share 5 V and ground. |
| 28BYJ-48 stepper | ULN2003 IN1 through IN4 go to D4–D7 in order. Power the motor through ULN2003 with a shared ground. |
| Keypad and encoder | Rows D2–D5, columns D6–D9. Encoder CLK D10, DT D11 and active-low switch D12. The serial output gives the key's ASCII value, signed detent position, and switch `1` pressed or `0` released. |
| Rotary encoder edge capture | Uses the same D10/D11/D12 pins. [Pin-change capture and calls](../examples/circuit/elegoo-uno-kit/rotary-encoder.md) |
| DHT11 and HC-SR04 | DHT11 data D7 with a pull-up to its supply. HC-SR04 TRIG D2 and ECHO D3. Leave at least two seconds between DHT11 reads and 60 ms between pings. |
| Joystick and thermistor | VRx A0, VRy A1, switch D2. The thermistor goes from 5 V to A2, with a 10k resistor from A2 to ground. See the [analog guide](circuit-api/analog-kit.md). |
| Photoresistor and water probe | LDR divider on A0 and water signal on A1. [Wiring and calibration](circuit-api/analog-kit.md#estimate-light-in-lux-or-water-depth-in-millimeters) |
| Sound module | AO to A0, DO to D3, with shared 5 V and GND. [Sound module guide](circuit-api/sound.md) |
| RGB LED | Red D6, green D5, blue D3, with one resistor per channel. Native PWM uses Timer0 and Timer2 at about 490 Hz. See the [RGB guide](circuit-api/rgb-led.md). |
| HC-SR501 | OUT D7 on the kit example. See the [PIR guide](circuit-api/pir.md) for supply and module jumper settings. |
| SG90 servo | Signal D9 or D10, rated external servo supply, and shared ground. The provider owns Timer1 while attached. [Native SG90 guide](../examples/circuit/elegoo-uno-kit/servo-sg90-native.md) |
| Buzzers, relay and EEPROM | Active buzzer D6, passive D5, relay driver D8. EEPROM is internal. See the [outputs and EEPROM guide](circuit-api/uno-kit-io.md). |
| NEC infrared | Use the kit lesson D11 wire and poll continuously. See the [IR guide](circuit-api/ir-nec.md). |
| NEC infrared LED | D3 → 1 kΩ → IR LED anode, LED cathode → GND. [Circuit Designer bench](../examples/circuit/elegoo-uno-kit/infrared-send-uno.json) |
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
| **Photoresistor and water probe** | `LightCalibrate(adc0, lux0, adc1, lux1, adc2, lux2)` and `WaterCalibrate(adc0, mm0, adc1, mm1, adc2, mm2)` store three measured points. `LightLux(raw)` and `WaterDepth(raw)` give estimated whole lux or millimeters. Invalid operations return `-32768`. |
| **Sound module** | `SoundBegin(channel, do_pin, active_high)` accepts `-1` for an unused input. Configure `SoundWindow(samples, trigger, release)`, then call `SoundPoll` frequently. Use `SoundPeak` and `SoundActive` after a complete window. `SoundRaw` reads AO once and `SoundComparator` reads DO independently. |
| **RGB LED** | `RgbBegin(0)` selects common cathode, and `RgbBegin(1)` selects common anode. `RgbWrite(red, green, blue)` and `RgbBrightness(level)` take values from 0 to 255. `RgbClear` turns off all three channels. |
| **HC-SR501 PIR** | `PirBegin(pin, warmup_seconds)` starts with GPIO D2–D13. Call `PirPoll` frequently to advance warm-up and detect edges. Read `PirReady` and `PirLevel` after polling. See the [PIR guide](circuit-api/pir.md) for the return values. |
| **SG90 servo** | `Sg90Begin(pin)` starts calibrated position control on D9 or D10. Use `Sg90Angle(degrees)` or `Sg90Pulse(microseconds)`. `Sg90Wait(ms)` waits while hardware PWM continues. `Sg90Detach` stops the pulse train and restores the kit timer. |
| **Buzzer and relay** | `BuzzerBegin(pin, active_high)`, `BuzzerSet(0 or 1)`, `BuzzerTone(frequency, milliseconds)` and `BuzzerSilence`. `RelayBegin(pin, active_high)`, `RelaySet(0 or 1)` and `RelayPulse(milliseconds)`. Timed calls block and return the pin to its inactive level. |
| **Cooperative buzzer and relay** | `BuzzerStart(ms)` sounds an active buzzer, `BuzzerToneStart(hz, ms)` starts a passive note and `RelayPulseStart(ms)` starts a relay pulse. Call `SignalsPoll` frequently. Use `BuzzerSilence` or `RelayCancel` to return the output to inactive immediately. [Timing and polling](circuit-api/uno-kit-io.md) |
| **Internal EEPROM** | `UnoEepromLength` returns 1024. `UnoEepromRead(address)` reads a byte. `UnoEepromUpdate(address, byte)` skips unchanged values, verifies changes and returns `0` when unchanged or `1` when programmed. [Block record API](../examples/circuit/elegoo-uno-kit/eeprom-block.md) |
| **NEC infrared** | `IrNecBegin(pin)` enables foreground capture on D2–D13. `IrNecPoll` returns `1` for a frame, `2` for a resolved repeat, `0` while waiting, or a negative status. Read `IrNecAddressByte(0 or 1)`, `IrNecCommand` and `IrNecExtended` after a positive result. `IrNecEnd` stops capture. Use D11 for the kit example. |
| **MFRC522** | `Mfrc522Begin` initializes the reader and `Mfrc522Version` reads its revision. `Mfrc522Poll` returns `1` for a new tag, `0` for a quiet field or a negative error. After a tag, use `Mfrc522UidLength`, `Mfrc522UidByte(index)`, `Mfrc522AtqaByte(index)`, `Mfrc522Sak` and `Mfrc522Type`. This API reads Type A tag identifiers. |
| **LCD1602** | `ParallelLcdCursor(column, row)` uses zero-based coordinates. `ParallelLcdText` writes counted text and `ParallelLcdPut` writes one character. Select entry direction with `ParallelLcdLeftToRight` or `ParallelLcdRightToLeft`, and pass 0 or 1 to `ParallelLcdAutoscroll`. Use `ParallelLcdHome` to restore the viewport while keeping text. |
| **MAX7219 matrix chain** | `Max7219Begin(devices, intensity)` selects 1–8 modules. Device 0 is nearest. Use `Max7219Row(device, row, pattern)`, `Max7219Column`, `Max7219Pixel`, `Max7219Brightness`, `Max7219Sleep`, and `Max7219Clear`. [Chain API and wiring](../examples/circuit/elegoo-uno-kit/max7219-chain-native.md) |
| **Stepper** | `StepperBegin(rate)` starts at logical position zero. Use `StepperMoveTo(position)` and call `StepperRun` frequently while `StepperMoving` is true. Rate is 1–1000 half-steps per second. Run returns `1` for an advance or `0` while waiting. `StepperStop` holds the coils, `StepperRelease` turns them off, and `StepperPosition` reads the logical position. |
| **Keypad and encoder** | `KeypadBegin(ms)` sets debounce and `KeypadHold(ms)` enables one hold event per press. `KeypadScan` returns `1` on a change. `KeypadState(index)` returns `0` up, `1` down, `2` pressed, `3` released or `4` held. `KeypadChar(index)` returns the kit layout character as ASCII. `EncoderBegin(edges)` accepts 1, 2 or 4 edges per detent. `EncoderPoll` returns `-1`, `0` or `1` for direction and `-2` if not set up. Read `EncoderPosition` and `EncoderButton` after polling. |
| **DHT11 and HC-SR04** | After `Dht11Begin(pin)`, `Dht11Read` returns `0` or an error. Read `Dht11Temperature` in signed tenths of °C and `Dht11Humidity` in tenths of % RH only after success. `Hcsr04Begin(trigger, echo)` selects pins. `Hcsr04Millimeters` returns 20–4000 mm or an error. `-1` means configuration, `-2` timeout, `-3` out of range, `-4` bad DHT11 checksum. |
| **nRF24L01+** | `Nrf24Begin(channel)` sets up one byte with the default address. For a different address or a packet up to 32 bytes, use `Nrf24AddressByte(index, byte)` and `Nrf24Configure(channel, size)`. Set `Nrf24AutoAck(1, retries, delayUs)` on both peers before `Nrf24Listen(1)` on the receiver. Use `Nrf24Send` for one byte or stage a packet with `Nrf24Write` and `Nrf24Transmit`. `Nrf24Poll` returns 1 for a packet, 0 for an empty FIFO or a negative error. Read a received byte with `Nrf24Byte(index)` before polling again. |

A successful write or setup returns `0`. A read of a field or RAM byte
returns its value or a negative error. `KitWait(ms)` is convenient in a
sensor-only loop. Skip blocking waits and serial printing in display refresh
loops to keep the display steady.

## Verify on a development machine

| Example | What the replay checks |
| --- | --- |
| **5461AS** | Both firmware builds show `1.23`, with blanking between digit selects and about 70% on-time. |
| **DS1307** | ACK Pascal and CrispBASIC read `12:34:56` and `12:34:57` over A4/A5 in the wired simulator replay. [Circuit Designer bench](../examples/circuit/elegoo-uno-kit/ds1307-uno.json) |
| **QMI8658C** | ACK Pascal and CrispBASIC read the locked sample and report X acceleration bytes `52 / 18` on both I²C addresses. [Circuit Designer bench](../examples/circuit/elegoo-uno-kit/qmi8658c-uno.json) |
| **NEC infrared** | Both builds decode a standard button, its hold repeat, and an extended frame, and reject a corrupt frame and stale repeat in simavr. |
| **NEC infrared send** | ACK C, ACK Pascal, CrispBASIC, CrispLogo and Arduino emit standard and extended NEC plus a short repeat on a 37.7 kHz carrier. [Waveform replay](../tools/test-uno-kit-ir-transmit-avr.mjs) |
| **MFRC522** | ACK Pascal and CrispBASIC print the synthetic tag's UID and SAK once per presentation in bw-board. [Circuit Designer bench](../examples/circuit/elegoo-uno-kit/mfrc522-uno.json) |
| **Analog kit** | Both builds select A0/A1/A2, report the raw readings, apply the joystick dead zone, convert the thermistor to 25.0 °C and read the active-low D2 switch. |
| **Photoresistor and water probe** | ACK C, ACK Pascal, CrispBASIC and CrispLogo read 400 counts on A0 and 270 then 440 on A1 in the wired bw-board replay. The water estimates change from 25 to 40 mm. [Circuit Designer bench](../examples/circuit/elegoo-uno-kit/calibration-uno.json) |
| **Sound module** | ACK C, ACK Pascal, CrispBASIC and CrispLogo read four scripted A0 windows and separate D3 levels. The alarm starts at the trigger threshold, holds in the hysteresis band, and ends at the lower release threshold. |
| **RGB LED** | Both builds drive D6/D5/D3 at about 490 Hz. Replays check 25%, 50%, and 100% logical duty, half brightness and off for both LED polarities. |
| **HC-SR501 PIR** | Both builds ignore startup pulses, adopt an initial high level without a start event, and report end, start, end on later D7 transitions. The short fixture uses a one-second warm-up. |
| **SG90 servo** | Both builds produce 1500, 1300 and 1700 µs pulses in 20 ms frames, then drive the signal low and restore the kit timer. The replay covers D9 and D10. |
| **Buzzers and relay** | Both builds produce the timed beep, passive tone and relay pulse, then return the outputs to inactive. |
| **Cooperative buzzer and relay** | Both builds overlap a buzzer and active-low relay, cross a Timer1 wrap, cancel pending outputs and release them when the simulator changes Timer1 mode. Pass `--cooperative` to the signals replay. |
| **Internal EEPROM** | Both builds preserve data across reboot, skip repeat programming and return distinct timeout and readback errors. |
| **Internal EEPROM block** | Both builds check the address range before writing, skip unchanged bytes, verify changed bytes and report the completed prefix on failure. Pass `block` to the EEPROM replay. |
| **LCD, stepper, keypad and encoder** | Both builds show the two expected LCD lines, produce eight half-steps in each direction and release the coils. Input replay checks contact bounce, keypad ghost rejection, both directions and the switch. |
| **LCD entry modes** | All six native routes agree on right-to-left addressing, autoscroll shifts in both directions, clearing, and restoring the viewport with Home. Pass `lcd-entry` to the GPIO replay. |
| **MAX7219 chain** | The SPI replay checks the order of two chips on one LOAD pulse, NO-OP words, separate row state, pixel and column updates, and per-device brightness and shutdown. [Chain replay](../tests/replay-uno-kit-max7219-chain.mjs) |
| **Keypad hold** | All six native routes replay one hold per press across bounce, timer wrap and ambiguous key patterns. Pass `inputs-hold` to the GPIO replay. |
| **Rotary encoder edge capture** | The [IRQ replay](../tests/replay-uno-kit-encoder-irq.mjs) checks edges during foreground work, switch bounce, a reset with a pending edge, and an atomic position read across a byte boundary. Pass `demo` for the six example images. |
| **DHT11 and HC-SR04** | Both builds read scripted sensor pulses and report timeout, checksum and range failures. |
| **nRF24L01+** | Paired Uno firmware gets MAX_RT after five retries with no listener, then sends byte 14 successfully after the receiver starts. [Paired replay](../tools/test-uno-kit-nrf24-paired.mjs) |
| **nRF24L01+ variable lengths** | The same pair sends 1 and 32 bytes after enabling ACK and dynamic mode. The receiver reports the packet length and the first and last bytes. [Radio guide](../examples/circuit/nrf24/README.md#send-variable-length-packets) |

ACK EM BASIC and Cowgol produced the same expected LCD viewport, matrix SPI
frames, keypad events and encoder edges in the AVR8js replays. Static SRAM
includes initialized data and BSS, including the Cowgol arena. Stack use
and physical boards remain open.

| Workflow | ACK EM BASIC flash / static SRAM | Cowgol flash / static SRAM |
| --- | ---: | ---: |
| LCD1602 entry modes | 27,380 / 292 B | 4,518 / 654 B |
| MAX7219 chain | 20,932 / 178 B | 5,648 / 752 B |
| Keypad hold | 27,060 / 292 B | 5,742 / 783 B |
| Encoder capture | 27,720 / 274 B | 4,248 / 665 B |

To rebuild and run all eight images on the wired bw-board models, set
`ACK_AVR_OBJ`, `ACK_AVR_SOURCE` and `COWGOL_SOURCE` as above. Point
`BW_BOARD_PACKAGE_DIR` to a bw-board checkout or installed package with its
Node dependencies available. Use a revision with the MAX7219 cascade fix
for the two-matrix fixture. The command keeps the HEX images and the
Cowgol bootstrap under the output directory.

```sh
tools/replay-uno-kit-bw-board.sh "$BW_BOARD_PACKAGE_DIR" out/uno-kit-board
```

[Board revisions and wired test results](../notes/circuit-qualification.md#december-2026-wired-bw-board-checks-for-the-uno-kit)

The repository has replay tools for [display output](../tools/test-uno-kit-display-avr.mjs),
[I²C traffic](../tools/test-uno-kit-i2c-avr.mjs), [IR receive](../tests/uno-kit-infrared-native.c),
[RFID SPI traffic](../tests/replay-uno-kit-rfid.mjs), [LCD and controls GPIO](../tools/test-uno-kit-gpio-avr.mjs),
[DHT11 and HC-SR04 pulses](../tests/uno-kit-sensing-native.c),
[analog ADC](../tools/test-uno-kit-analog-avr.mjs), [buzzers and relay](../tests/uno-kit-signals-native.c),
[sound ADC and DO](../tests/uno-kit-sound-native.c),
[RGB PWM](../tools/test-uno-kit-rgb-avr.mjs), [PIR motion](../tests/uno-kit-pir-native.c),
[SG90 pulses](../tests/replay-uno-kit-servo.mjs),
[EEPROM](../tests/replay-uno-kit-eeprom.mjs),
and [nRF24L01+ SPI and CE](../tests/replay-uno-kit-nrf24.mjs).
The JavaScript tools print their invocation with no arguments. The IR, sound, sensor and buzzer tests
use `simavr` and `libelf` and take the path to one HEX file. For the PIR
replay, build a copy of the example with a one-second warm-up. These are
GPIO and bus fixtures. Physical kit verification remains open.
