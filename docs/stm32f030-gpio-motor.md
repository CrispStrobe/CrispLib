# GPIO, button debounce, LED PWM, L293D, and servo on STM32F030

In Brickwright, open **Circuit → Examples** and search for **CrispLib GPIO
and motor timing**. Choose **STM32F030** and a language, switch to **Sim mode**, hold the button briefly, and release
it. The LED changes duty cycle, the motor turns both ways and brakes, and the
servo moves toward each endpoint in turn. The console reports `GPIO OK` or
`GPIO-OK` when the example finishes.

Each example runs native Cortex-M0 code on the STM32F030F4 model with the
reset 8 MHz HSI clock. The port uses GPIOA and TIM14 at 1 MHz for blocking,
bounded output timing. [STM32F030 port](../c/ports/stm32f030/gpio-circuit.c) ·
[ST reference manual RM0360](https://www.st.com/resource/en/reference_manual/rm0360-stm32f030x4x6x8xc-and-stm32f070x6xb-advanced-armbased-32bit-mcus-stmicroelectronics.pdf)

## Wiring

| Pin | Connection |
| --- | --- |
| PA2 | Momentary switch to ground with the STM32 internal pull-up. A pressed button reads 0. |
| PA3 | The signal input of a servo that accepts 3.3 V logic. The fixture uses a separate 5 V servo supply and common ground. |
| PA4, PA5 | L293D input 1 (pin 2) and input 2 (pin 7). |
| PA6 | L293D enable 1,2 (pin 1). The 10 kΩ pull-down holds it low when the STM32 pins are inputs during reset. |
| PA7 | LED anode through 1 kΩ. Wire the cathode to ground. |
| PA9 | USART1 TX at 115200 baud, 8-N-1. |
| VDD, VDDA, VSS | 3.3 V and the shared ground. |

The Circuit Editor uses its H-bridge model for the L293D control signals.
On the physical DIP L293D, connect the motor to pins 3 and 6, logic supply
VCC1 to 5 V at pin 16, and motor supply VCC2 to pin 8. Ground pins 4, 5,
12, and 13 as well as the unused enable and inputs. A 3.3 V GPIO high meets
the driver's 2.3 V input-high minimum under these supply conditions.
Physical STM32 hardware measurements are pending. [L293D datasheet](https://www.ti.com/lit/ds/symlink/l293d.pdf)

## Circuit services

Pass the service number and four arguments. Use zero for unused arguments.
Valid GPIO IDs are 0–7 for PA0–PA7. Bad arguments return −1.

| Service | Arguments | Behavior |
| --- | --- | --- |
| 1 · Mode | pin, mode | Select input (0), push-pull output (1), or input with pull-up (2). Entering output mode starts low. |
| 2 · Write | pin, level | Write 0 or 1 to a configured output. |
| 3 · Read | pin | Read the digital pin level as 0 or 1. |
| 4 · Wait | milliseconds | Wait 0–32767 ms using TIM14. |
| 5 · Debounce | state, level, samples | Return a new state after one input sample. Initialize state to the first stable level. Its low bit is the debounced level. The required consecutive sample count is 1–255. The example samples every 4 ms and accepts three consecutive readings. |
| 6 · PWM | pin, duty %, period ms, cycles | Emit pulses on a configured output. Duty is 0–100, period and cycles are positive, and total time is at most 32767 ms. High time rounds to the nearest millisecond. The output ends low. |
| 7 · Motor | enable, input 1, input 2, command | Use three different output pins. Commands are coast (0), forward (1), reverse (2), and dynamic brake (3). The provider lowers enable before changing either input. Brake leaves enable high and both inputs low. |
| 35 · Servo | pin, high ms, frames | Set the pin to output and emit 1 or 2 ms pulses in 20 ms frames, up to 1638 frames. The output ends low. |

Before driving the L293D, set PA6, PA4, and PA5 to output with service 1.
Send `7,6,4,5,1` to move forward, then `7,6,4,5,0` to coast.

| Consumer | Example call after configuring the three outputs |
| --- | --- |
| ACK EM BASIC | Set `OP%=7`, `A%=6`, `B%=4`, `C%=5`, `D%=1`, then `CALL clbcircuit(OP%,A%,B%,C%,D%,R%)`. [Full BASIC example](../examples/circuit/stm32f030/gpio-motor-ack.bas) |
| CrispBASIC | `R% = FNclcircuit(7,6,4,5,1)`. [Full CrispBASIC example](../examples/circuit/stm32f030/gpio-motor.bas) |
| CrispLogo | `make "result (clcircuit 7 6 4 5 1)`. [Full Logo example](../examples/circuit/stm32f030/gpio-motor.lgo) |
| Cowgol | `var result := ClCircuit(7, 6, 4, 5, 1);`. [Full Cowgol example](../examples/circuit/stm32f030/gpio-motor.cow) |
| ACK Pascal | `result := clcircuit(7, 6, 4, 5, 1);`. [Full Pascal example](../examples/circuit/stm32f030/gpio-motor.p) |

## Build and replay

Use the same [compilers and runtime profiles](stm32f030-spi-sensors.md#build-and-verify)
as the STM32 SPI/I²C example. The GPIO and SPI/I²C examples use different
firmware providers and share some pins. Keep the wiring matched to the
firmware image.

```sh
# In CrispLib
tools/build-stm32f030-circuit.sh gpio-motor /tmp/stm32-gpio-motor

# In Brickwright
for consumer in ack-basic crispbasic logo cowgol pascal; do
  node scripts/verify-crisplib-gpio-motor-firmware.mjs \
    "/tmp/stm32-gpio-motor/$consumer.bin" stm32f030
done
```

The replay applies repeatable press and release bounce to each image in the
wired simulator. It checks LED current and pulse timings, motor enable and
direction at the pins, motion in both directions, release of enable on reset,
a held-button wait, and both servo pulse widths and endpoint commands.
