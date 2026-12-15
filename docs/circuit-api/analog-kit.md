# Analog inputs in the ELEGOO Uno kit

Start with [KitAnalog](../../bindings/arduino/examples/KitAnalog/KitAnalog.ino) in Arduino IDE, or the [native Pascal and CrispBASIC examples](../uno-kit-native.md) and [Python example](../../examples/circuit/elegoo-uno-kit/python_analog.py).

| Part | Uno wiring | What the reading means |
| --- | --- | --- |
| Joystick | VRx → A0, VRy → A1, SW → D2. Use 5 V and a shared ground. The D2 input has a pull-up. | Each axis is a raw count. After calibration, −1000 and +1000 are the endpoints. The center dead zone returns 0. SW is active low. |
| MF52D 10k/B3950 thermistor | NTC from 5 V to A2, 10 kΩ fixed resistor from A2 to ground. | Temperature in tenths of °C, over −20 to 100 °C. These are nominal readings for the kit divider. |
| Potentiometer | Outer terminals to 5 V and ground. Wiper to A0. | Raw 0–1023, or 0–1000 after calibrating the two endpoints. Reverse the endpoints to reverse the reading. |
| CdS photoresistor | Photoresistor from 5 V to A0, 1 kΩ fixed resistor from A0 to ground, as in kit lesson 3.4. | Higher counts mean brighter light with this wiring. Use a meter and the calibration below to estimate lux. |
| Exposed-trace water-level probe | `+` → 5 V, `−` → GND, `S` → A1 in the paired example. Lesson 2.17 uses A0 by itself. | The module's stated output is 0–2.4 V. Calibrate with known depths on the exposed traces. [ELEGOO module reference](https://wiki.elegoo.com/en/oshw-getting-started-%26-kits/watersensor-uno) |

Use the joystick and thermistor wiring together for KitAnalog. The remaining rows are separate wiring options for the same input operations. The Uno's 10-bit ADC uses AVcc as its voltage reference. Keep analog inputs within the board's supply range. On a Pico, use 3.3 V-compatible signals and a 3.3 V divider. The Python example uses GP26/GP27 for the joystick, GP28 for the divider and GP2 for the switch. [Microchip AVR ADC documentation](https://developerhelp.microchip.com/xwiki/bin/view/products/mcu-mpu/8-bit-avr/getting-started/8-bit-avr-adc/)

## Calibrate your readings

For a potentiometer or a relative sensor reading, record a raw ADC count at each
of the two conditions you want to call zero and full. Arduino's
`Crisp::analogScale(raw, zero, full)` clips between those conditions and returns
0–1000. CrispBASIC uses `FNCircuitAnalogScale` and Pascal uses `ClAnalogScale`.

For the joystick, keep the stick centered and record each axis's raw idle value.
The example starts with 512 and a dead zone of 20 counts. Replace the center and
endpoints with your measurements if it drifts or reaches full scale too early.

For the thermistor, `Crisp::ntcTemperature(raw)` or `AnalogTemperature(raw, 1)` assumes the NTC at the supply side as wired above. For an NTC at the ground side, pass `false` or `0`. The calculation interpolates the nominal B3950 curve. Compare against a reference thermometer if you need tighter accuracy than the kit part and resistor allow. Invalid C/native results use the value `-32768`. The Python binding returns `None` for an out-of-range thermistor reading. [Adafruit thermistor divider and calibration reference](https://learn.adafruit.com/thermistor/using-a-thermistor)

## Estimate light in lux or water depth in millimeters

| Route | Example |
| --- | --- |
| Arduino Uno | [KitCalibration](../../bindings/arduino/examples/KitCalibration/KitCalibration.ino), Serial Monitor at 9600 baud |
| Native Uno and classic Nano | [CrispBASIC](../../examples/circuit/atmega328p/uno-kit-calibration.bas), [ACK Pascal](../../examples/circuit/atmega328p/uno-kit-calibration.p), [ACK C](../../examples/circuit/atmega328p/uno-kit-calibration.c), or [CrispLogo](../../examples/circuit/atmega328p/uno-kit-calibration.lgo), profile `analog` |
| Pico with MicroPython or CircuitPython | [python_calibration.py](../../examples/circuit/elegoo-uno-kit/python_calibration.py) with [analog_kit.py](../../bindings/micropython/analog_kit.py) |
| Circuit Designer | [Wired Uno calibration bench](../../examples/circuit/elegoo-uno-kit/calibration-uno.json) with a native Uno HEX from the row above |

Each example prints the raw light and water ADC counts, then the estimated
whole lux and millimeters on the next line. Replace the illustrative constants
with measurements from your own setup.

1. **Light.** Use a lux meter next to the photoresistor at three stable levels
   across the range you care about. Record the ADC count and the meter reading
   at each level. The divider response varies by part, light source and
   resistor value. Repeat the calibration if those change.
   [Adafruit photoresistor reference](https://learn.adafruit.com/photocells/overview)
2. **Water.** Mark a dry point and two known depths on the exposed section.
   Keep the connector and components above water. Record the settled ADC
   count at each depth using the same liquid and probe orientation as your
   project. Composition and residue affect the response. Use a fresh
   calibration if conditions change.
   [ELEGOO kit water lesson](https://wiki.elegoo.com/en/oshw-getting-started-%26-kits/watersensor-uno)
3. Enter the three `(ADC, reference)` pairs in increasing lux or depth order,
   with reference values in 0–32767. ADC codes must be distinct and move
   consistently in either direction. CrispLib interpolates between the measured
   points and clips outside the endpoints. Compare an intermediate reading to
   the meter or ruler to check the estimate before using it.

```cpp
#include <CrispAnalogSensors.h>
Crisp::Photoresistor light(A0);
Crisp::WaterLevel water(A1);
// Example fixture values. Replace them with your calibration pairs.
bool calibrate() {
    return light.calibrate({100, 0}, {300, 100}, {700, 1100}) &&
           water.calibrate({80, 0}, {210, 20}, {440, 40});
}
```

Call `light.lux()` or `water.millimeters()` to take and convert a reading.
Pass an existing ADC count to either method to convert the same sample you
displayed with `raw()`. Uncalibrated or invalid readings return `-32768`.
Invalid calibration leaves the previous curve in place.

In CrispBASIC use `FNCircuitLightCalibrate` and `FNCircuitWaterCalibrate` with
six alternating ADC and reference integers. In Pascal the names are
`ClLightCalibrate` and `ClWaterCalibrate`. Then pass a successful ADC count
to `LightLux` or `WaterDepth` with the same language prefix. Portable C exposes
the same curve through `crisp_analog_curve_set` and `crisp_analog_curve_read`.

On the Pico, wire the divider to 3V3 and GP26. Connect the water output to
GP27 only if it stays within the Pico ADC's input range. Use a shared ground.
The sample converts the runtime's 16-bit ADC readings to 10-bit counts.
Calibrate on the board where you will run the example.

For the electret module's analog samples and digital threshold output, use
the [sound module guide](sound.md).

### Run the simulated Uno bench

Import the [wired calibration bench](../../examples/circuit/elegoo-uno-kit/calibration-uno.json)
and load one of the native Uno HEX files. The first serial pair gives
ADC counts `400 270`. The next pair gives `350 25` in lux and millimeters.
Raise **Probe wetness** from 31.4% to 51.2% in the stimulus panel. Expect
`400 440`, followed by `350 40`.

The simulation sets the divider resistance and probe response to exercise
the sample calibration. Use measured calibration points with physical sensors.
