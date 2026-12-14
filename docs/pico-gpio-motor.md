# Native Pico GPIO, button, LED PWM and L293D

Open **Circuit → Examples**, search for **CrispLib GPIO and motor
timing**, and choose **Pico** or **Pico 2** and a language. Start the
simulation, then press and release the button. The LED first pulses at
25% duty, then runs a full-duty pulse. The L293D drives forward and in
reverse, brakes, then coasts. The serial console reports `GPIO OK`.

Use the named functions in the [GPIO and button](circuit-api/gpio.md),
[LED PWM](circuit-api/led-pwm.md), and [L293D](circuit-api/l293d.md) device
references for application code. Each reference has examples in all five
languages. The timing bench uses the low-level calls shown here to verify
valid and invalid operations against the same driver.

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
| GP2 | Normally open pushbutton to ground and a 10 kΩ pull-up to 3.3 V. |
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

Set up the [Pico SDK and the language compilers](pico-gpio-peripherals.md#build-and-replay).
Build the five programs for the requested board.

```sh
tools/build-pico-circuit.sh gpio-motor /tmp/pico-gpio-motor pico
tools/build-pico-circuit.sh gpio-motor /tmp/pico2-gpio-motor pico2
```

Pico uses UF2 in the simulator. Pico 2 uses ARM ELF in LabWired and the
builder also writes UF2. For CrispBASIC you can edit the example, use the
matching board recipe in **Export CrispLib firmware project…**, and load
the rebuilt result into the saved Circuit project.
[Export and reimport instructions](circuit-api/README.md#load-rebuilt-firmware-onto-your-circuit)

Replay from a Brickwright checkout with dependencies installed.

```sh
node scripts/verify-crisplib-gpio-motor-firmware.mjs /tmp/pico-gpio-motor/crispbasic.uf2
node scripts/verify-crisplib-gpio-motor-firmware.mjs /tmp/pico2-gpio-motor/crispbasic.elf pico2
```

The verifier replays the same bouncing button waveform and checks that
the LED draws current, that the 25% PWM pulses are 5 ms in 20 ms frames,
and that the output ends low. It measures the motor sequence and resets
the CPU during forward motion to verify that the enable pull-down takes
effect. The Pico 2 replay also holds the button and checks that the
motor remains disabled. Qualification covers the wired simulator.
