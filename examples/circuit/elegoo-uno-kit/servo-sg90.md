# Move the SG90 servo

## Arduino Uno

Install **Servo** by Arduino in Library Manager if it was not installed with
CrispLib. Open **File → Examples → CrispLib → KitServo** on an Uno R3. Start
with the horn unloaded. The sketch moves to its configured midpoint, then
commands 45° and a 1700 µs pulse before stopping the signal.

| Servo lead | Connect to |
| --- | --- |
| Signal, usually orange or yellow | Uno D9 |
| Power, usually red | An external regulated supply rated for your servo (typically 4.8–5 V for an SG90) |
| Ground, usually brown | Supply ground and Uno GND |

Confirm the colors on your module. The separate supply must handle the
servo's starting and stall current. [TowerPro SG90 analog specifications](https://towerpro.com.tw/product/sg90-analog/)

```cpp
#include <CrispServo.h>

Crisp::ServoSG90 servo;

void setup() {
    if (servo.attach(9)) servo.writeAngle(45);
}
```

| Call | Behavior |
| --- | --- |
| `attach(pin)` | Start at the midpoint of the current calibration. The default is 1000–2000 µs. Returns `false` for an invalid pin or if the Arduino Servo backend has no channel. |
| `attach(pin, minUs, maxUs)` | Calibrate and attach in one call. An already attached pin keeps its current pulse if it fits the new range. |
| `setEndpoints(minUs, maxUs)` | Set ordered endpoints within the Arduino backend's 544–2400 µs limits. If attached, preserve the current pulse where possible. Move to the nearest new endpoint if necessary. |
| `writeAngle(degrees)` | Map 0–180 into the configured endpoints. |
| `writeMicroseconds(us)` | Set a pulse width within those endpoints. |
| `readAngle()`, `readMicroseconds()` | Return the stored command, or `-1` when detached. The servo provides no position feedback. |
| `detach()` | Stop pulses and drive the signal low, even during a pulse. |

Invalid commands return `false` and preserve the last valid command. Use
conservative endpoints until you know the travel of your particular servo.
The numbers in `writeAngle` describe positions within that calibrated span.

CrispLib uses Arduino Servo's interrupt-driven refresh. On the Uno R3 that
uses Timer1, so Timer1 features such as `analogWrite` PWM on D9/D10 compete
with the servo backend. The wrapper keeps angle and pulse commands separate
and uses explicit microsecond limits even for narrow calibrations. The
standard Arduino `Servo::write` recognizes both angle and pulse arguments,
and its AVR `attach(pin, min, max)` stores endpoint offsets in 4 µs units.
[Arduino Servo API](https://github.com/arduino-libraries/Servo/blob/master/docs/api.md) · [AVR Servo source](https://github.com/arduino-libraries/Servo/blob/1.2.2/src/avr/Servo.cpp)

The [Arduino waveform replay](../../../tests/replay-arduino-uno-servo.mjs)
uses the [servo smoke sketch](../../../tests/fixtures/arduino/uno-sg90-smoke/uno-sg90-smoke.ino).

## Native Uno R3 and classic Nano

The [native SG90 guide](servo-sg90-native.md) has the C, CrispBASIC and
ACK Pascal examples for 20 ms hardware PWM on D9 or D10.

## MicroPython and CircuitPython on a Pico

Copy [servo_sg90.py](../../../bindings/micropython/servo_sg90.py) and run
[python_servo.py](python_servo.py). Connect signal to GP9 and use the external
servo supply with a common ground. The example uses 50 Hz PWM, moves to the
calibrated midpoint, commands 45° and 1700 µs, then detaches. Check that the
part accepts 3.3 V control before connecting a replacement servo.

`ServoSG90(write_duty, min_us=1000, max_us=2000)` accepts a callback that writes
the 16-bit electrical duty of a PWM output. Call `attach()`,
`write_angle(degrees)` or `write_microseconds(pulse_us)`, and `detach()`.
`set_endpoints(min_us, max_us)` accepts ordered endpoints in 544–2400 µs.
`pulse_us` gives the commanded width or `None` while detached.
