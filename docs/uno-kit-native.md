# ELEGOO Uno kit in Pascal and CrispBASIC

These programs target an **Arduino Uno R3 or classic 16 MHz Nano**. Use the
[kit wiring guide](../examples/circuit/elegoo-uno-kit/README.md) for the DS1307,
QMI8658C, 5461AS, IR receiver and MFRC522. Both languages link the same integer AVR provider. The
provider uses A4/A5 for I²C and Timer 1 for timing. The display and standalone
74HC595 routes share D8–D10. The kit examples compile as native firmware.

| Part | CrispBASIC | ACK Pascal |
| --- | --- | --- |
| **5461AS** | [Show 1.23](../examples/circuit/atmega328p/uno-kit.bas) | [Show 1.23](../examples/circuit/atmega328p/uno-kit.p) |
| **QMI8658C** | [Print accelerometer X bytes](../examples/circuit/atmega328p/uno-kit-imu.bas) | [Print accelerometer X bytes](../examples/circuit/atmega328p/uno-kit-imu.p) |
| **DS1307** | [Print the clock](../examples/circuit/atmega328p/uno-kit-clock.bas) | [Print the clock](../examples/circuit/atmega328p/uno-kit-clock.p) |
| **NEC infrared receiver** | [Decode the kit handset](../examples/circuit/atmega328p/uno-kit-infrared.bas) | [Decode the kit handset](../examples/circuit/atmega328p/uno-kit-infrared.p) |
| **MFRC522** | [Print kit tag IDs](../examples/circuit/atmega328p/uno-kit-rfid.bas) | [Print kit tag IDs](../examples/circuit/atmega328p/uno-kit-rfid.p) |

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

For the Pascal IR and RFID builds, append `infrared` or `rfid` to select the
matching provider. Selecting one provider keeps the linked image within Uno
flash. For example:

```sh
ACK_AVR_OBJ=/path/to/ack-build ACK_AVR_SOURCE=/path/to/ack \
  tools/build-uno-kit-pascal.sh examples/circuit/atmega328p/uno-kit-rfid.p /tmp/crisp-rfid-pascal rfid
```

Upload the HEX using the Uno or classic Nano board profile. The display
runs continuously. The clock, IMU, IR and RFID examples report over USB
serial at 9600 baud. The native IR example polls the original kit D11 pin.
Keep its polling loop free of delays. The RC522 uses D10 select, D9 reset and
the hardware SPI pins D11–D13, with 3.3 V level translation as shown in the
[MFRC522 guide](../examples/circuit/elegoo-uno-kit/mfrc522.md). Run each example
with its own pin map.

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
| **NEC infrared** | `IrNecBegin(pin)` enables foreground capture on D2–D13. `IrNecPoll` returns `1` for a frame, `2` for a resolved repeat, `0` while waiting, or a negative status. Read `IrNecAddressByte(0 or 1)`, `IrNecCommand` and `IrNecExtended` after a positive result. `IrNecEnd` stops capture. Use D11 for the kit example. |
| **MFRC522** | `Mfrc522Begin` initializes the reader and `Mfrc522Version` reads its revision. `Mfrc522Poll` returns `1` for a new tag, `0` for a quiet field or a negative error. After a tag, use `Mfrc522UidLength`, `Mfrc522UidByte(index)`, `Mfrc522AtqaByte(index)`, `Mfrc522Sak` and `Mfrc522Type`. This API reads Type A tag identifiers. |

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

The repository has replay tools for [display output](../tools/test-uno-kit-display-avr.mjs),
[I²C traffic](../tools/test-uno-kit-i2c-avr.mjs), [IR receive](../tests/uno-kit-infrared-native.c) and [RFID SPI traffic](../tests/replay-uno-kit-rfid.mjs).
The JavaScript tools print their invocation with no arguments. The IR test
uses `simavr` and `libelf`, and takes the path to one HEX file. These are GPIO and bus fixtures. Physical kit verification remains open.
