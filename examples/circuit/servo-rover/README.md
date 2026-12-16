# Orange continuous-rotation servo rover

Mount two orange three-wire 360° servos on opposite sides of a brick chassis. Mount wheels on the servo shafts and put a freely turning caster or a smooth skid under the other end. Mount the controller and a separate regulated 5 V servo supply above the chassis. Connect the servo supply ground and the controller ground together. Verify the signal, supply and ground positions on your actual plugs before connecting power.

| Controller | Left signal | Right signal | Program |
| --- | --- | --- | --- |
| Raspberry Pi Pico | GP16 | GP17 | [C](rover.c), [ACK BASIC](rover-ack.bas), [ACK Pascal](rover.p), [native CrispBASIC](rover.bas), [MicroPython](rover.py) |
| Arduino Uno R3, 16 MHz ATmega328P | D9 | D10 | [C for CrispLLVM or avr-gcc](rover-avr.c) |
| ESP32 or ESP32-S3 | GPIO18 | GPIO21 | [MicroPython](rover.py), with the pin constants changed |

Start with the wheels raised. These examples use 1500 µs as the initial neutral and 50 Hz as the frame rate. Find the stop pulse separately for each servo by adjusting its neutral constant in small steps. The left wheel receives longer pulses for forward motion, and the mirrored right wheel receives shorter ones. If the wheels turn the wrong way for your mounting, invert the appropriate offsets. The timed pivot needs adjustment for the surface and chassis.

## Build and run

- **Pico C with ACK.** From this repository's root, run `ack -mrp2040 -ansi -O -Iinclude -o rover.uf2 examples/circuit/servo-rover/rover.c c/ports/rp2040/servo.c` with the RP2040-enabled ACK toolchain. The C program also builds with the Pico SDK using `examples/circuit/pico-i2c/CMakeLists.txt`, `-DCIRCUIT_GPIO_ONLY=ON`, and `-DPROGRAM_C=/absolute/path/to/rover.c`.
- **Pico CrispBASIC, ACK BASIC, and ACK Pascal.** Set `CRISPBASIC` to the CrispBASIC CLI, `PICO_SDK_PATH` to the installed Pico SDK, and `ACK` to the RP2040-enabled ACK executable. Run `tools/build-pico-circuit.sh servo-rover /absolute/output/path`. The native Basic and Pascal programs send both wheel signals in the same 20 ms frames through `ServoPairUs`.
- **Uno C with CrispLLVM.** Open `rover-avr.c` under the `atmega328p-console` target and build the Intel HEX. For a terminal build, use `avr-gcc -mmcu=atmega328p -Os rover-avr.c -o rover.elf`, then `avr-objcopy -O ihex -R .eeprom rover.elf rover.hex`. The program owns Timer1, which provides a 50 Hz signal on D9 and D10.
- **MicroPython.** Copy `rover.py` to a Pico with current MicroPython firmware and run it from the REPL. For ESP32, use the GPIO numbers in the table and a firmware build that provides `PWM.duty_ns()`.

The programs drive straight, pause, pivot and repeat four times. Each program sends neutral between segments and before it finishes. The Uno continues to send neutral until reset.
