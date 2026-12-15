# SG90 on a native Uno R3 or classic Nano program

Use the native C, CrispBASIC or ACK Pascal example on a 16 MHz ATmega328P.
Connect the servo signal to D9. The provider also supports choosing D10.
Power the servo from a regulated supply suitable for its model and connect the
supply ground to board GND. Start with the horn unloaded.
[SG90 wiring and calibration](servo-sg90.md)

## Build and run

Run these commands from the CrispLib checkout. For BASIC, set `CRISPBASIC` to
its CLI. For Pascal, set `ACK_AVR_OBJ` and `ACK_AVR_SOURCE` to the matching
AVR tool staging and source checkout. Both builders produce an Uno HEX image.

```sh
tools/build-uno-kit-basic.sh examples/circuit/atmega328p/uno-kit-servo.bas out/servo-basic
tools/build-uno-kit-pascal.sh examples/circuit/atmega328p/uno-kit-servo.p out/servo-pascal servo
```

For C, use AVR GCC with the native kit startup and Timer1 provider.

```sh
avr-gcc -mmcu=atmega328p -DF_CPU=16000000UL -DCRISP_UNO_KIT_CONSOLE_ONLY \
  -Os -ffunction-sections -fdata-sections -Wl,--gc-sections -Iinclude \
  examples/circuit/atmega328p/main.c examples/circuit/atmega328p/uno-kit-servo.c \
  c/ports/atmega328p/uno-kit-circuit.c c/ports/atmega328p/uno-kit-servo.c \
  c/core/i2c_gpio.c -o servo.elf
avr-objcopy -O ihex -R .eeprom servo.elf servo.hex
```

The [C source](../atmega328p/uno-kit-servo.c), [CrispBASIC source](../atmega328p/uno-kit-servo.bas)
and [Pascal source](../atmega328p/uno-kit-servo.p) follow the same sequence.
Each starts at its calibrated midpoint, moves to 45°, commands a
1700 µs pulse, and stops the signal. Open a serial monitor at 9600 baud.
For ACK Pascal the final lines are `1700` and `0`. The other examples label
the pulse and report that the servo stopped.

## Native calls

Use the names below with `Cl` in ACK Pascal, `FNCircuit` in CrispBASIC and
lowercase `cl` in C. For example, `ClSg90Angle(45)` moves to 45° within the
calibrated range. `Sg90Begin(pin)` uses that range, initially 1000–2000 µs.

| Operation | Contract |
| --- | --- |
| `Sg90Attach(pin, minUs, maxUs)` | Start one output on D9 or D10 at the center of the requested range. |
| `Sg90Endpoints(minUs, maxUs)` | Set ordered endpoints within 544–2400 µs. Preserve the current pulse if it still fits, or clamp it to the nearest new endpoint. |
| `Sg90Angle(degrees)` | Map an angle from 0 to 180 into the configured range. |
| `Sg90Pulse(us)` | Program a pulse within the configured range. |
| `Sg90Read`, `Sg90Attached` | Return the programmed pulse or `-1` when detached, and `1` when attached or `0` otherwise, respectively. The servo supplies no position feedback. |
| `Sg90Wait(ms)` | Wait while the hardware keeps generating pulses. Use 0–32767 ms. |
| `Sg90Detach` | Stop the signal, drive it low and restore the old Timer1 configuration. |

The setter and wait operations return `0` on success. A negative result
reports an invalid argument (`-1`), a timer configuration conflict (`-2`), or
a stalled timer during a wait (`-3`).

Timer1 drives the 20 ms frames without an ISR. Its period changes while a
servo is attached. Use `Sg90Wait` during that time. Keep other Timer1 users,
including the general kit waits, buzzer timing, native I²C and SPI timing,
inactive until detach. Timer0 and Timer2 remain available for the kit RGB LED.

[Build setup](../../../docs/uno-kit-native.md) · [Waveform replay](../../../tests/replay-uno-kit-servo.mjs)
