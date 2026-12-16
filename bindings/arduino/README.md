# CrispLib for Arduino Uno R3

From the CrispLib repository, build the library ZIP with Python 3.

```sh
python3 tools/package-arduino.py CrispLib-uno.zip
```

In Arduino IDE select **Sketch → Include Library → Add .ZIP Library**, choose
`CrispLib-uno.zip`, then select **Tools → Board → Arduino Uno**. The first
programs are under **File → Examples → CrispLib**. Arduino IDE's bundled
AVR `Wire` and `SPI` libraries supply the board buses. The ZIP includes the
portable C sources, and the sketches need neither a separate CrispLib checkout
nor bus callbacks. [Arduino library installation](https://support.arduino.cc/hc/en-us/articles/5145457742236-Add-libraries-to-Arduino-IDE)

For `KitServo`, install **Servo** by Arduino (1.2.2 or newer) from **Library Manager**.

## Pick a device

| Device | Sketch | Setup and first read/write |
| --- | --- | --- |
| Joystick and NTC thermistor | `KitAnalog` | `Crisp::joystickAxis(analogRead(A0), 0, 512, 1023, 20)` and `Crisp::ntcTemperature(analogRead(A2))`. [Analog wiring](../../docs/circuit-api/analog-kit.md) |
| Photoresistor and water probe | `KitCalibration` | Use `Crisp::Photoresistor light(A0)` and `Crisp::WaterLevel water(A1)`. Calibrate three reference points, then call `light.lux()` or `water.millimeters()`. [Calibration guide](../../docs/circuit-api/analog-kit.md#estimate-light-in-lux-or-water-depth-in-millimeters) |
| Sound module | `KitSound` | `Crisp::Sound sound(A0, 3);`, `sound.begin(16, 64, 16)`, `sound.sample()`, `sound.peak()` and `sound.comparator()`. [Sound wiring and thresholds](../../docs/circuit-api/sound.md) |
| RGB LED | `KitRgbLed` | `Crisp::RgbLed led;`, `led.begin()`, `led.write(64, 128, 255)`, `led.setBrightness(128)`. [RGB wiring](../../docs/circuit-api/rgb-led.md) |
| HC-SR501 PIR | `KitPir` | Use `CrispPir.h` to poll motion start and end after warm-up. [PIR wiring and calls](../../docs/circuit-api/pir.md) |
| SG90 servo | `KitServo` | Use `CrispServo.h` to attach the servo, write an angle or pulse width, and detach. [Servo wiring and calls](../../examples/circuit/elegoo-uno-kit/servo-sg90.md) |
| Buzzers and relay | `KitOutputs` | Active buzzer `digitalWrite`, passive buzzer `tone`, and a timed relay-driver pulse. [Output wiring](../../docs/circuit-api/uno-kit-io.md) |
| Cooperative buzzers and relay | `KitTimedOutputs` | `Crisp::Relay relay(8)`, then `relay.begin()`, `relay.pulse(800)`, and `relay.update()` in the loop. Use `relay.cancel()` to turn it off immediately. [Timed outputs](../../docs/circuit-api/uno-kit-io.md) |
| Internal EEPROM | `KitEeprom` | Use `EEPROM.read(address)` and `EEPROM.update(address, value)` on the Uno. [EEPROM example](../../docs/circuit-api/uno-kit-io.md#internal-eeprom) |
| EEPROM records | `KitEepromBlock` | `Crisp::UnoEeprom::update(address, bytes, count)` verifies changed bytes. `Crisp::UnoEeprom::read(address, buffer, count)` restores the block. [EEPROM examples](../../docs/circuit-api/uno-kit-io.md#internal-eeprom) |
| DS1307 | `KitClock` | `Crisp::DS1307 rtc;`, `rtc.begin()`, `rtc.now(value)` |
| HC-SR04 | `KitMotion` | `Crisp::HC_SR04 sonar(2, 3);`, `sonar.begin()`, `sonar.distanceCm()` |
| DHT11 | `KitMotion` | `Crisp::DHT11 weather(A0);`, `weather.begin()`, `weather.read(celsius, percent)` |
| 74HC595 | `KitMotion` | `Crisp::ShiftRegister595 leds(8, 9, 10);`, `leds.begin()`, `leds.writePin(0, true)` |
| LCD1602A | `KitLCD` | `Crisp::LCD1602 lcd(12, 11, 5, 4, 3, 2);`, `lcd.begin()`, `lcd.print("Hello")` |
| LCD1602A entry modes | `KitLCDEntry` | Set `lcd.rightToLeft()`, `lcd.leftToRight()` or `lcd.autoscroll(on)` before writing characters. |
| MAX7219 matrix | `KitMotion` | `Crisp::Max7219Matrix matrix(11, 13, 12);`, `matrix.begin()`, `matrix.pixel(0, 0)` |
| MAX7219 chain | `KitMatrixChain` | Provide eight row bytes per extra panel and pass its zero-based index to `row`, `pixel`, `brightness` or `sleep`. |
| Membrane keypad | `KitInputs` | `Crisp::Keypad4x4 keypad(rows, columns);`, `keypad.begin()`, `keypad.update()`, `keypad.firstPressed()` |
| Rotary encoder | `KitInputs` | `Crisp::RotaryEncoder encoder(10, 11);`, `encoder.begin()`, `encoder.update()`, `encoder.position()` |
| Rotary encoder edge capture | `KitEncoderCapture` | `Crisp::InterruptEncoder encoder(2, 3);`, `encoder.begin(4)`, `encoder.position()`. [Wiring and interrupt ownership](../../examples/circuit/elegoo-uno-kit/rotary-encoder.md) |
| 28BYJ-48 with ULN2003 | `KitMotion` | `Crisp::Stepper28BYJ48 motor(4, 5, 6, 7);`, `motor.begin()`, `motor.moveTo(512)`, call `motor.run()` repeatedly |
| QMI8658C | `KitImu` | `Crisp::QMI8658C imu;`, `imu.begin()`, `imu.read(sample)` |
| 5461AS and 74HC595 | `KitSevenSegment` | `Crisp::SevenSegment4 display(segments, digitPins);`, `display.begin()`, `display.setNumber(123, 2)`, `display.refresh()` in each loop |
| AX-1838HS infrared receiver | `KitInfrared` | `Crisp::NecReceiver receiver(2);`, `receiver.begin()`, `receiver.read(frame)` |
| NEC infrared LED on D3 | `KitInfraredSend` | `Crisp::NecSender sender;`, `sender.send(0x00, 0x45)`, `sender.sendRepeat()`. Uses Timer 2 on a 16 MHz Uno or classic Nano. |
| MFRC522 RFID | `KitRfid` | `Crisp::MFRC522 reader(10, 9);`, `reader.begin()`, `reader.poll(tag)` |
| nRF24L01+ | `RadioLink` | `Crisp::RF24 radio(9, 10);`, `radio.begin(76, address)`, `radio.setAutoAck()`, then `radio.send(uint8_t(14))` or `radio.listen()` and `radio.readByte()` |
| nRF24L01+ variable lengths | `RadioPackets` | After `setAutoAck()`, call `setDynamicPayloads()`. Use `send(bytes, size)` and `receivePacket(bytes, capacity)`. |
| nRF24L01+ multiple pipes and ACK data | `RadioNetwork` | Configure addresses, open the receiver's pipe, and queue a reply with `writeAckPayload`. See the [RF24 comparison](../../examples/circuit/nrf24/README.md#rf24-148-compatibility). |

See the [device wiring and API notes](../../examples/circuit/elegoo-uno-kit/README.md)
and the [kit coverage comparison](../../docs/elegoo-uno-starter-kit.md).
[NEC receiver wiring](../../docs/circuit-api/ir-nec.md) · [RFID reader wiring](../../examples/circuit/elegoo-uno-kit/mfrc522.md)

`RadioLink` uses the same addressed packets as the
[two-Uno portable C example](../../examples/circuit/nrf24/README.md).

For the radio, `begin()` checks register readback. A `false` result calls
for checking power, SPI and CE/CSN wiring. Use a regulated 3.3 V radio
supply. `readByte()` returns `-1` when no byte is available or a read fails.
Use `receive(buffer, length)` for distinct packet (`1`), empty (`0`) and
negative error results. With `setAutoAck()` on both nodes, a successful
`send` confirms the peer radio acknowledged the packet. Leaving ACK disabled
reports local transmission. Match channel, address and fixed payload length
on both nodes.
