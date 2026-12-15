# Four-lead RGB LED

| Route | Board | Example |
| --- | --- | --- |
| Arduino C++ | Uno R3 and classic Nano | [KitRgbLed](../../bindings/arduino/examples/KitRgbLed/KitRgbLed.ino) |
| CrispBASIC | Native ATmega328P | [uno-kit-rgb.bas](../../examples/circuit/atmega328p/uno-kit-rgb.bas) |
| ACK Pascal | Native ATmega328P | [uno-kit-rgb.p](../../examples/circuit/atmega328p/uno-kit-rgb.p), profile `rgb` |
| MicroPython and CircuitPython | Raspberry Pi Pico | [python_rgb.py](../../examples/circuit/elegoo-uno-kit/python_rgb.py) with [rgb_led.py](../../bindings/micropython/rgb_led.py) |

## Wire the kit LED

Connect red to D6, green to D5, and blue to D3, each through its own
220 Ω resistor. Connect the common cathode to GND. On the ELEGOO lesson
2.2 LED the common lead is the longest. For a common-anode replacement,
connect the common lead to 5 V and select common-anode polarity in code.
Check the color lead order against the LED's pinout.

## Set a color

```cpp
#include <CrispRgbLed.h>

Crisp::RgbLed led;

void setup() {
    if (led.begin()) {
        led.write(64, 128, 255);
        led.setBrightness(128);
    }
}

void loop() {}
```

`begin()` uses the ELEGOO pins and common-cathode polarity. Use
`begin(red, green, blue, Crisp::RgbLed::CommonAnode)` for a common-anode LED.
Arduino accepts any three distinct PWM-capable pins. On Uno R3 and classic
Nano, `tone()` uses the timer for PWM on D3 and D11, and Arduino Servo uses
the timer for PWM on D9 and D10. Choose pins with the other devices in mind.

In native CrispBASIC use `FNCircuitRgbBegin(0)`, or `ClRgbBegin(0)` in
Pascal. Pass `1` for common anode. Then call `RgbWrite(red, green, blue)`,
`RgbBrightness(level)` or `RgbClear` with the same language prefix. Native
calls return `0` on success and `-1` for invalid input or a missing setup.
The [Uno kit guide](../uno-kit-native.md) has both build commands.

Each channel and brightness use 0–255. Brightness scales the last color
without changing it. `clear()` sets all three channels to zero and preserves
brightness. Arduino's `end()` also releases the three pins as inputs.
Native firmware uses D6/D5/D3, owns Timer0 and Timer2 at about 490 Hz, and
uses Timer1 for the kit clock. Run the native example alone when other
devices share these pins or timers.

On the Pico, run the Python example with the same resistors on GP6, GP5
and GP3. Use GND for common cathode or 3V3(OUT) for common anode and set
`COMMON_ANODE` accordingly. The example uses 500 Hz hardware PWM and presents
the same 0–255 color and brightness calls through `RgbLed`.
