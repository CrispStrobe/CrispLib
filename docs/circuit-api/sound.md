# ELEGOO sound sensor module

The March 2025 ELEGOO Most Complete Uno R3 kit lesson 2.19 uses the four-pin large microphone module. **AO** supplies the microphone signal as a voltage. **DO** supplies the hardware comparator level, with a threshold set by the module's trimmer. You can use either output or both. A three-pin module with just DO can use the comparator API. [ELEGOO sound sensor tutorial](https://wiki.elegoo.com/en/oshw-getting-started-%26-kits/sound-sensor)

| Module | Uno R3 | Pico |
| --- | --- | --- |
| AO | A0 | AO through 10 kΩ to GP26, with 15 kΩ from GP26 to GND |
| DO | D3 | GP3 through a 5 V to 3.3 V level shifter |
| VCC | 5 V | 5 V supply |
| GND | GND | GND shared with the 5 V supply |

Check the labels on the module before connecting. The AO divider scales 5 V
to 3.0 V on GP26. Keep AO and DO within the Pico's 3.3 V range at the MCU
pins. [Raspberry Pi Pico datasheet](https://datasheets.raspberrypi.org/pico/pico-datasheet.pdf)

## Detect sound

Read the comparator in your main loop for the quickest setup. The kit example treats HIGH as detection. If your module signals LOW on detection, select active-low polarity. Turn the trimmer until your sound makes DO switch.

Use AO when you want a software threshold or want to compare relative levels. Take one sample on each call and collect 2 to 256 samples per window. CrispLib reports the highest ADC reading minus the lowest. At or above the trigger count, the software alarm turns on. At or below the lower release count, it turns off. Counts between the thresholds keep the current state. The example uses 64 and 16 counts on the Uno's 10-bit ADC. Measure peaks in quiet and with your sound, then tune the thresholds for your setup. [Arduino analog inputs](https://docs.arduino.cc/learn/microcontrollers/analog-input/)

A window's duration depends on how often you call the sampler. For consistent results, sample at a regular cadence and print less often than you sample. Peak-to-peak counts describe relative signal amplitude. They carry no calibration to sound pressure.

| Event | Value | Meaning |
| --- | --- | --- |
| `WAIT` | 0 | Collecting samples |
| `WINDOW` | 1 | New peak, alarm state unchanged |
| `START` | 2 | New peak crossed or met the trigger |
| `END` | 3 | New peak fell to or below release |

## Arduino

Install the [CrispLib Arduino ZIP](../../bindings/arduino/README.md) and open [KitSound](../../bindings/arduino/examples/KitSound/KitSound.ino). Select **Arduino Uno**, upload, and open Serial Monitor at 115200 baud. Watch the peak and AO alarm while the built-in LED shows DO.

Create `Crisp::Sound sound(A0, 3)` and call `sound.begin(16, 64, 16)`. Call `sound.sample()` once per sample. Read `sound.peak()` and `sound.active()` when a window completes. Read `sound.comparator()` at any time after `begin()`. For a comparator-only module, use `Crisp::Sound sound(-1, 3)`, then call `begin()` and `comparator()`. A third constructor argument of `false` selects active-low polarity. Use `sound.analog()` for a single ADC reading outside the window. An unavailable reading returns `-1`.

## Portable C and native Uno languages

For portable C, include `crisp/sound.h` and link `c/core/sound.c`. Zero-initialize a `struct crisp_sound_window`, call `crisp_sound_window_begin(&window, 16, 64, 16)`, and feed each unsigned ADC count to `crisp_sound_window_push(&window, sample)`. Use `crisp_sound_window_peak(&window, &peak)` to read each completed peak, and `crisp_sound_comparator(level, active_high)` to normalize a digital input separately.

| Operation | Pascal | CrispBASIC |
| --- | --- | --- |
| Set AO channel, DO pin and polarity | `ClSoundBegin(0, 3, 1)` | `FNCircuitSoundBegin(0, 3, 1)` |
| Set samples, trigger and release counts | `ClSoundWindow(16, 64, 16)` | `FNCircuitSoundWindow(16, 64, 16)` |
| Feed one AO reading | `ClSoundPoll` | `FNCircuitSoundPoll` |
| Read last peak and alarm | `ClSoundPeak`, `ClSoundActive` | `FNCircuitSoundPeak`, `FNCircuitSoundActive` |
| Read DO | `ClSoundComparator` | `FNCircuitSoundComparator` |
| Read an AO count separately | `ClSoundRaw` | `FNCircuitSoundRaw` |

AO channels are 0 to 5. DO takes Uno pins D2 to D13. Pass `-1` for whichever route is unused and `0` for active-low DO. Setup returns `0` on success. A `-1` indicates invalid configuration or an unavailable reading. With AO enabled, a raw read or poll returns `-2` on ADC timeout.

[Native Pascal example, using the `sound` build profile](../../examples/circuit/atmega328p/uno-kit-sound.p) · [Native CrispBASIC example](../../examples/circuit/atmega328p/uno-kit-sound.bas) · [Build setup](../uno-kit-native.md)

The [ACK C example](../../examples/circuit/atmega328p/uno-kit-sound.c)
uses profile `sound`. The [CrispLogo example](../../examples/circuit/atmega328p/uno-kit-sound.lgo)
uses profile `analog` with the same A0/D3 wiring and 16-sample window.

The [simavr fixture](../../tests/uno-kit-sound-native.c) checks the ADC
peaks, alarm hysteresis and independent comparator readback in both
native examples. Build it with `simavr` and `libelf`, then pass the native
example's HEX file to the fixture executable.

## MicroPython and CircuitPython

Copy [sound.py](../../bindings/micropython/sound.py) to the board and run [python_sound.py](../../examples/circuit/elegoo-uno-kit/python_sound.py). It reads GP26 and GP3 on a Pico with the wiring above. It uses 4096 and 1024 as starting thresholds for ADC readings scaled to 16 bits.

Pass the ADC and digital reader functions to `Sound(read_analog, read_digital)`. Call `sample()` to feed the next ADC reading and read `peak` and `active` on a completed window. Call `analog()` for a single ADC reading outside the window and `comparator()` for DO. For DO alone, construct `Sound(read_digital=read_digital)` and call `comparator()`. Use `active_high=False` for active-low modules.
