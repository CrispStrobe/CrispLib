# Orange continuous-rotation servo rover

Mount two orange three-wire 360° servos on opposite sides of a brick chassis. Mount wheels on the servo shafts and put a freely turning caster or a smooth skid under the other end. Mount the controller and a separate regulated 5 V servo supply above the chassis. Connect the servo supply ground and the controller ground together. Verify the signal, supply and ground positions on your actual plugs before connecting power.

| Controller | Left signal | Right signal | Program |
| --- | --- | --- | --- |
| Raspberry Pi Pico | GP16 | GP17 | [C](rover.c), [ACK BASIC](rover-ack.bas), [ACK Pascal](rover.p), [native CrispBASIC](rover.bas), [MicroPython](rover.py) |
| Arduino Uno R3 or classic Nano, 16 MHz ATmega328P | D9 | D10 | [C for CrispLLVM or avr-gcc](rover-avr.c) |
| Arduino Mega 2560 | D11 | D12 | [C for avr-gcc](rover-avr.c) |
| ESP32 or ESP32-S3 | GPIO18 | GPIO21 | [MicroPython](rover.py) |
| ESP8266 | GPIO4 | GPIO5 | [MicroPython](rover.py) |
| STM32F030 | PA6 | PA7 | [Standalone C](rover-stm32f030.c) |
| STC89C52RC, 22.1184 MHz crystal, 12T mode | P1.0 | P1.1 | [Standalone SDCC C](rover-stc89.c) |

Start with the wheels raised. These examples use 1500 µs as the initial neutral and 50 Hz as the frame rate. Find the stop pulse separately for each servo by adjusting its neutral constant in small steps. The left wheel receives longer pulses for forward motion, and the mirrored right wheel receives shorter ones. If the wheels turn the wrong way for your mounting, invert the appropriate offsets. The timed pivot needs adjustment for the surface and chassis.

## Build and run

- **Pico C with ACK.** From this repository's root, run `ack -mrp2040 -ansi -O -Iinclude -o rover.uf2 examples/circuit/servo-rover/rover.c c/ports/rp2040/servo.c` with the RP2040-enabled ACK toolchain. The C program also builds with the Pico SDK using `examples/circuit/pico-i2c/CMakeLists.txt`, `-DCIRCUIT_GPIO_ONLY=ON`, and `-DPROGRAM_C=/absolute/path/to/rover.c`.
- **Pico CrispBASIC, ACK BASIC, and ACK Pascal.** Set `CRISPBASIC` to the CrispBASIC CLI, `PICO_SDK_PATH` to the installed Pico SDK, and `ACK` to the RP2040-enabled ACK executable. Run `tools/build-pico-circuit.sh servo-rover /absolute/output/path`. The native Basic and Pascal programs send both wheel signals in the same 20 ms frames through `ServoPairUs`.
- **Arduino C.** For the Uno or classic Nano, open `rover-avr.c` under the `atmega328p-console` target in CrispLLVM. For a terminal build, run `avr-gcc -mmcu=atmega328p -Os rover-avr.c -o rover.elf` from this example directory. Use `-mmcu=atmega2560` for the Mega. Convert the result with `avr-objcopy -O ihex -R .eeprom rover.elf rover.hex`. The program owns Timer1.
- **MicroPython.** Copy `rover.py` to the board and run it from the REPL. The program selects pins for Pico, ESP32, ESP32-S3, and ESP8266. ESP8266 uses the [port's 10-bit PWM duty API](https://docs.micropython.org/en/latest/esp8266/quickref.html#pwm-pulse-width-modulation). Pico and the ESP32 variants use `PWM.duty_ns()`.
- **STM32F030 C.** Build from the repository root with the command below. Flash the resulting image to the STM32F030 at `0x08000000`. The program starts from reset and owns TIM3, which drives PA6 and PA7. Supply the STM32 from 3.3 V and share ground with the servo supply.

```sh
arm-none-eabi-gcc -mcpu=cortex-m0 -mthumb -Os -ffreestanding -nostdlib \
  -Ic/ports/stm32f030 -T examples/circuit/stm32f030/flash.ld \
  examples/circuit/servo-rover/rover-stm32f030.c -o rover.elf
arm-none-eabi-objcopy -O ihex rover.elf rover.hex
```

**STC89C52RC C.** Run `sdcc -mmcs51 --model-small rover-stc89.c` from this example directory and flash the resulting `.ihx`. Set the board's clock mode to 12T for the example's 22.1184 MHz crystal. Timer 0 times both pulses in the same frame and Timer 1 is available for the UART. Trim `LEFT_STOP_US` and `RIGHT_STOP_US` separately. [STCmicro datasheet](https://stcmicro.com/datasheet/STC89C52RC_Features.pdf)

The programs drive straight, pause, pivot and repeat four times. Each program sends neutral between segments and before it finishes. The AVR, STM32, and STC89 programs continue sending neutral until reset.
