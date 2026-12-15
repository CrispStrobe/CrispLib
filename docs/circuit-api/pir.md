# HC-SR501 PIR motion sensor

The HC-SR501 reports motion by driving its digital OUT high. It needs about a minute after power-up to settle. CrispLib ignores edges during this interval, reads the first trusted OUT level as a baseline, and reports later transitions. [ELEGOO HC-SR501 tutorial](https://wiki.elegoo.com/en/oshw-getting-started-%26-kits/hcsr501-uno)

## Wire and adjust the module

| HC-SR501 terminal | Uno R3 |
| --- | --- |
| VCC | 5 V |
| OUT | D7, configured as an input |
| GND | GND |

Use the labels on the board to identify the pins. The kit module signals approximately 3.3 V at OUT when high. Power it from 5 V for this circuit. The output supplies a logic signal. Use a separate driver for a relay or other load. [ELEGOO wiring and pin levels](https://wiki.elegoo.com/en/oshw-getting-started-%26-kits/hcsr501-uno)

- **H, repeatable.** Motion can extend the high period. Move through the detection area, then remain still until the output goes low.
- **L, single trigger.** Each high period ends after the module's set delay. Further motion can be missed while the module is holding or in its short blocking interval.
- **Knobs.** Set a short delay while testing. Change sensitivity to suit the room, and move across the detection area. Jumper and knob layouts can vary by board. [PIR trigger modes and adjustments](https://wiki.elegoo.com/en/oshw-getting-started-%26-kits/hcsr501-uno)

An END event means OUT went low. It describes the module's hold interval and cannot determine the moment a person stopped moving or whether someone is still in the room. Sample OUT often enough to see the module's high and low periods.

## Run the Arduino sketch

Open [KitPir](../../bindings/arduino/examples/KitPir/KitPir.ino) after installing the [CrispLib Arduino ZIP](../../bindings/arduino/README.md). Select **Arduino Uno**, upload, and open Serial Monitor at 115200 baud. Power the module with the Uno, wait for `PIR ready`, then move across its field of view. The onboard LED shows the trusted level. The serial monitor prints `Motion start` and `Motion end` on the observed edges.

Use `Crisp::Pir pir(7)` and `pir.begin()`. The default wait is 60,000 ms. Use `begin(warmupMs)` with a different value when needed. `pir.update()` returns `CRISP_PIR_NONE`, `CRISP_PIR_MOTION_START`, `CRISP_PIR_MOTION_END`, or `CRISP_PIR_ERROR`. `pir.ready()` shows whether a trusted level is available. `pir.motion()` returns `true` for a trusted high level, and `pir.level()` returns `0`, `1`, or `-1` while warming up. If OUT is already high at the first trusted sample, the LED turns on without a `Motion start` message.

## Portable C, native Pascal and CrispBASIC

Include `crisp/pir.h` and link `c/core/pir.c`. Start with a zero-initialized `struct crisp_pir`. Call `crisp_pir_begin(&pir, nowMs, CRISP_PIR_HCSR501_WARMUP_MS)`, then pass the sampled digital level and the current unsigned millisecond clock to `crisp_pir_update(&pir, level, nowMs)`. Use `crisp_pir_level(&pir)` and `crisp_pir_ready(&pir)` to read the current trusted state.

The native Uno examples use the same event numbers: `0` no new edge, `1` motion start, `2` motion end, and `-1` invalid setup or poll. Initialize with `ClPirBegin(7, 60)` in Pascal or `FNCircuitPirBegin(7, 60)` in CrispBASIC. The delay argument is in seconds. Call `ClPirPoll` or `FNCircuitPirPoll` each time through the loop. Poll at least every 32 ms during warm-up so the foreground provider can extend its 16-bit hardware timer. The examples wait 10 ms after each poll.

[Native Pascal example](../../examples/circuit/atmega328p/uno-kit-pir.p) · [Native CrispBASIC example](../../examples/circuit/atmega328p/uno-kit-pir.bas) · [Native Uno build setup](../uno-kit-native.md)

## MicroPython and CircuitPython on a Pico

The kit's OUT is approximately 3.3 V. With shared ground, connect OUT to GP7 and power the module from a suitable 5 V supply. Run [python_pir.py](../../examples/circuit/elegoo-uno-kit/python_pir.py) with [pir.py](../../bindings/micropython/pir.py) on the board. The program supports MicroPython or CircuitPython and mirrors the trusted level to the onboard LED. Verify the OUT voltage if the module differs from the kit part. [PIR electrical levels](https://make.cs.umass.edu/uc/pir.html)

`Pir(read_pin)` accepts a callable returning the current digital level. `update()` returns `NONE`, `MOTION_START`, or `MOTION_END`. `ready` indicates that the first trusted sample has arrived. `level` is `None` until then, and `motion` is a boolean.
