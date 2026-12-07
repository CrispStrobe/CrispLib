# Native Pico GPIO, button, LED PWM and L293D

Build a Pico UF2 from any of the five programs below. They use the
same GPIO provider on the simulated RP2040. Each program checks a
pull-up button, pulses a green LED, and commands forward, reverse,
brake and coast on one L293D channel. The native firmware is qualified
in simulation. Brickwright's Code examples also have a wired Uno
profile with human-visible LED pulse timing.

| Consumer | Source | Initialization and call |
| --- | --- | --- |
| CrispBASIC | [gpio-motor.bas](../examples/circuit/pico-i2c/gpio-motor.bas) | The SDK startup calls `crisp_rp2040_circuit_init()`. Use `FNclcircuit(service,a,b,c,d)`. |
| CrispLogo | [gpio-motor.lgo](../examples/circuit/pico-i2c/gpio-motor.lgo) | The SDK startup initializes the provider. Use `(clcircuit service a b c d)`. |
| Cowgol | [gpio-motor.cow](../examples/circuit/pico-i2c/gpio-motor.cow) | The SDK startup initializes the provider. Include `circuit.coh` and call `ClCircuit(service,a,b,c,d)`. |
| ACK EM BASIC | [gpio-motor-ack.bas](../examples/circuit/pico-i2c/gpio-motor-ack.bas) | `CALL clbrpinit(R%)` initializes the provider. Use `CALL clbcircuit(OP%,A%,B%,C%,D%,R%)` with integer variables. |
| ACK Pascal | [gpio-motor.p](../examples/circuit/pico-i2c/gpio-motor.p) | Declare `crisp_rp2040_circuit_init` and `clcircuit` as external integer functions. Call initialization once before using `clcircuit(service,a,b,c,d)`. |

The C initialization and ACK BASIC initialization result are 0 on success,
or −2 if the bare clock cannot start. I²C applications may initialize
through `crisp_rp2040_i2c_circuit_init(scl,sda)`, which also enables the
board clock and reserves both bus pins.

## Wiring

| Pico pin | Circuit connection |
| --- | --- |
| GP2 | Normally open pushbutton to ground. Mode 2 enables the Pico pull-up. |
| GP13 | Green LED anode through a 1 kΩ resistor. Connect the cathode to ground. |
| GP9 | L293D 1,2EN with a 10 kΩ pull-down to ground for reset. |
| GP4 / GP5 | L293D 1A / 2A. |
| GP0 / GP1 | Reserved for UART0. The examples report status on GP0. |

Connect the motor to L293D 1Y and 2Y. Supply 5 V to VCC1 and VCC2 in
this fixture, connect every ground pin to the common ground, and hold
3,4EN low for the unused channel. The Pico supplies 3.3 V control
signals, which meet the L293D logic-high threshold.
[RP2040 datasheet](https://datasheets.raspberrypi.com/rp2040/rp2040-datasheet.pdf) ·
[TI L293D datasheet](https://www.ti.com/lit/ds/symlink/l293d.pdf)

## GPIO calls

Numeric pin arguments are GP numbers. This port accepts GP2–GP22 and
GP26–GP28, excluding pins reserved for an initialized I²C or SPI bus. Values
outside the signed 16-bit range or invalid pin and mode combinations
return −1. Unused arguments must be zero.

| Service | Arguments `a,b,c,d` | Behavior |
| --- | --- | --- |
| 1 · Set mode | pin, mode, 0, 0 | 0 = input, 1 = output initialized low, 2 = input with pull-up. |
| 2 · Write pin | pin, level, 0, 0 | Set an output low (0) or high (1). |
| 3 · Read pin | pin, 0, 0, 0 | Return the pad level as 0 or 1. Configure the pin first. |
| 4 · Wait | milliseconds, 0, 0, 0 | Block for 0–32,767 ms using the Pico timer. |
| 5 · Debounce | state, sample, samples, 0 | Update debouncing with a 0/1 sample and the previous packed state. Set samples to 1–255 (3 in the examples). Extract the stable level with `state mod 2` and the count with integer division by 2. |
| 6 · PWM | pin, duty percent, period ms, cycles | Emit a finite pulse train on an output. High time is the period × duty ÷ 100 rounded to the nearest millisecond. Duration is at most 32,767 ms and output ends low. |
| 7 · Motor | enable pin, first input pin, second input pin, command | Configure three distinct outputs first. 0 coasts, 1 drives forward, 2 drives reverse, and 3 brakes. The provider lowers enable before changing direction. |

Mode, write, wait, PWM and motor return 0 on success.
[Debounce details, language examples, and source map](circuit-peripherals.md) ·
[L293D commands and implementation](l293d.md) ·
[Pico GPIO implementation](../c/ports/rp2040/gpio_circuit.c)

For a motor-only program, use the [named Pico L293D API](pico-l293d.md).

## Build and replay

Follow the [Pico SDK or ACK build commands](pico-i2c.md#build-with-pico-sdk).
Set `PROGRAM=gpio-motor` before running them. For the SDK build also set
`CIRCUIT_GPIO_ONLY=ON`. The ACK example initializes GPIO directly.

From a Brickwright checkout with dependencies installed, replay each
resulting image.

```sh
node scripts/verify-crisplib-gpio-motor-firmware.mjs /path/to/firmware.uf2
```

The replay boots the UF2 twice, applies the same bouncing button waveform
to the solved board, and compares the LED and motor measurements across
both boots. A further replay resets the CPU while the motor is running
and checks that the L293D enable pull-down takes effect.
[Wired Pico fixture](https://github.com/CrispStrobe/brickwright/blob/main/overlay/scratch-gui/static/code-examples/crisplib-pico-gpio-motor-bench.json)
