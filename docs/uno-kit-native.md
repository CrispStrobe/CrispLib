# ELEGOO Uno kit in Pascal and CrispBASIC

These programs target an **Arduino Uno R3 or classic 16 MHz Nano**. Use the
[kit wiring guide](../examples/circuit/elegoo-uno-kit/README.md) for the DS1307,
QMI8658C and 5461AS. Both languages link the same integer AVR provider. The
provider uses A4/A5 for I²C and Timer 1 for timing. The display and standalone
74HC595 routes share D8–D10. The kit examples compile as native firmware.

| Part | CrispBASIC | ACK Pascal |
| --- | --- | --- |
| **5461AS** | [Show 1.23](../examples/circuit/atmega328p/uno-kit.bas) | [Show 1.23](../examples/circuit/atmega328p/uno-kit.p) |
| **QMI8658C** | [Print accelerometer X bytes](../examples/circuit/atmega328p/uno-kit-imu.bas) | [Print accelerometer X bytes](../examples/circuit/atmega328p/uno-kit-imu.p) |
| **DS1307** | [Print the clock](../examples/circuit/atmega328p/uno-kit-clock.bas) | [Print the clock](../examples/circuit/atmega328p/uno-kit-clock.p) |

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
`ACK_AVR_OBJ` points to the ACK build tree with its staging directory and
`ACK_AVR_SOURCE` points to the matching checkout.

```sh
ACK_AVR_OBJ=/path/to/ack-build ACK_AVR_SOURCE=/path/to/ack \
  tools/build-uno-kit-pascal.sh examples/circuit/atmega328p/uno-kit.p /tmp/crisp-display-pascal
```

Upload the HEX using the Uno or classic Nano board profile. The display
runs continuously. The clock and IMU examples send readings over the USB
serial port at 9600 baud. The IMU and clock examples need the corresponding
I²C devices connected.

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

A successful write or setup returns `0`. A read of a field or RAM byte
returns its value or a negative error. `KitWait(ms)` is convenient in a
sensor-only loop. Skip blocking waits and serial printing in display refresh
loops to keep the display steady.
