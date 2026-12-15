# Analog inputs in the ELEGOO Uno kit

Start with [KitAnalog](../../bindings/arduino/examples/KitAnalog/KitAnalog.ino) in Arduino IDE, or the [native Pascal and CrispBASIC examples](../uno-kit-native.md) and [Python example](../../examples/circuit/elegoo-uno-kit/python_analog.py).

| Part | Uno wiring | What the reading means |
| --- | --- | --- |
| Joystick | VRx → A0, VRy → A1, SW → D2. Use 5 V and a shared ground. The D2 input has a pull-up. | Each axis is a raw count. After calibration, −1000 and +1000 are the endpoints. The center dead zone returns 0. SW is active low. |
| MF52D 10k/B3950 thermistor | NTC from 5 V to A2, 10 kΩ fixed resistor from A2 to ground. | Temperature in tenths of °C, over −20 to 100 °C. These are nominal readings for the kit divider. |
| Potentiometer | Outer terminals to 5 V and ground. Wiper to A0. | Raw 0–1023, or 0–1000 after calibrating the two endpoints. Reverse the endpoints to reverse the reading. |
| Photoresistor | Photoresistor from 5 V to A0, 10 kΩ fixed resistor from A0 to ground. | Raw or calibrated relative light level. Higher counts mean brighter light in this wiring. |
| Water-level probe | AO → A0, power and ground as marked. Take readings with the probe at known depths. | The kit probe reports a raw analog level. For relative readings, record dry and wet calibration points for that probe. |
| Sound module | AO → A0 for the raw level. Use DO → D3 to read the board's adjustable threshold, where available. | AO is a sample of the microphone circuit. DO is the module's threshold output. |

Use the joystick and thermistor wiring together for KitAnalog. The remaining rows are separate wiring options for the same input operations. The Uno's 10-bit ADC uses AVcc as its voltage reference. Keep analog inputs within the board's supply range. On a Pico, use 3.3 V-compatible signals and a 3.3 V divider. The Python example uses GP26/GP27 for the joystick, GP28 for the divider and GP2 for the switch. [Microchip AVR ADC documentation](https://developerhelp.microchip.com/xwiki/bin/view/products/mcu-mpu/8-bit-avr/getting-started/8-bit-avr-adc/)

## Calibrate your readings

For the potentiometer, photocell or water-level probe, record a raw reading at each of the two conditions you want to call zero and full. In Arduino, `Crisp::analogScale(raw, zero, full)` clips between those conditions and returns 0–1000. CrispBASIC uses `FNCircuitAnalogScale` and Pascal uses `ClAnalogScale`. A 0–1000 result is a relative scale. The water-level and photocell examples require a separate calibration to report physical units.

For the joystick, keep the stick centered and record each axis's raw idle value. In the example, the default is 512 with a dead zone of 20 counts. Replace the center and endpoints with your measurements if it drifts or reaches full scale too early. The ADC can read a sound module's AO output one sample at a time. Use DO if you only need threshold crossings.

For the thermistor, `Crisp::ntcTemperature(raw)` or `AnalogTemperature(raw, 1)` assumes the NTC at the supply side as wired above. For an NTC at the ground side, pass `false` or `0`. The calculation interpolates the nominal B3950 curve. Compare against a reference thermometer if you need tighter accuracy than the kit part and resistor allow. Invalid C/native results use the value `-32768`. The Python binding returns `None` for an out-of-range thermistor reading. [Adafruit thermistor divider and calibration reference](https://learn.adafruit.com/thermistor/using-a-thermistor)
