# NEC infrared receive and transmit

Use the kit’s AX-1838HS receiver to read the 21-button remote from ELEGOO lesson 2.13. The receiver supplies an active-low digital signal and removes the 38 kHz carrier. The kit remote sends standard NEC frames with address `0x00`. Holding a button sends short repeat frames. [ELEGOO kit archive and tutorial](https://de.elegoo.com/blogs/arduino-projects/elegoo-uno-r3-project-the-most-complete-starter-kit-tutorial)

## Run the Arduino example

Wire the module's **DATA/S** terminal to **D2** on the Uno R3, **VCC** to **5 V**, and **GND** to **GND**. Match the module's labels. For a bare receiver, check the exact part's pinout. The packaged [KitInfrared sketch](../../bindings/arduino/examples/KitInfrared/KitInfrared.ino) uses an external interrupt. Move the lesson's original D11 signal wire to D2, or set the sketch to use D3.

1. Install the [CrispLib Arduino ZIP](../../bindings/arduino/README.md).
2. Open **File → Examples → CrispLib → KitInfrared**, select **Arduino Uno**, and upload.
3. Open Serial Monitor at 115200 baud. Press `POWER` once for `POWER`, then hold it for `POWER (repeat)` messages. Other NEC remotes show their decoded address and command.

`Crisp::NecReceiver receiver(2)` selects the pin. `begin()` starts reception and returns `false` if the pin lacks an external interrupt or another receiver already owns the adapter. Call `read(frame)` frequently from `loop()`. It returns `CRISP_IR_NEC_FRAME` for a new frame, `CRISP_IR_NEC_REPEAT` for a repeat resolved to its button, `CRISP_IR_NEC_NONE` if no event is available, or `CRISP_IR_NEC_INVALID` for a rejected capture. `end()` releases the interrupt. The adapter uses the existing Arduino microsecond clock and has one unread frame slot. A long pause in the foreground can drop later frames.

## Portable C

Include `crisp/ir_nec.h` and link `c/core/ir_nec.c`. Capture durations from the demodulator in microseconds, starting at its falling edge. Pass 67 timings from the leading mark through the stop mark for a command, or three timings for a repeat. The array alternates marks (low level on the kit module) and spaces (high). Leave out the idle time before and after the frame. [NEC timing and wire order](https://arduino-irremote.github.io/Arduino-IRremote/ir__NEC_8hpp_source.html)

| Call | Use |
| --- | --- |
| `crisp_ir_nec_decode(pulses, count, &frame)` | Validate a raw frame and decode the little-endian wire bytes. A repeat is identified without changing `frame`. |
| `crisp_ir_nec_receive(&receiver, pulses, count, end_us, &frame)` | Use zero-initialized state and the microsecond timestamp at each stop mark. The receiver associates a repeat with a recent full command. |
| `crisp_ir_nec_capture_begin`, `crisp_ir_nec_capture_edge`, `crisp_ir_nec_capture_read` | Connect an edge interrupt to the portable single-slot capture. The interrupt records lengths and the foreground reads complete commands. |
| `crisp_ir_elegoo_button(&frame)` | Get a lesson button label or a null pointer for an unrecognized command. |

The command is the decoded eight-bit value. For example, the older ELEGOO sketch prints `FFA25D` for POWER, and this API returns address `0x00` and command `0x45`. A valid inverse-address byte selects standard NEC. Other address byte pairs give a little-endian extended address. Both formats require the command complement. The decoder covers NEC and extended NEC. The short repeat decoder does not infer a hold from repeated full frames.

## Native Uno firmware in Pascal and CrispBASIC

The native adapter uses the kit's original **DATA → D11** wiring. It also accepts D2–D13 if the chosen pin is free. It polls the pin in the foreground using the native kit's 2 MHz Timer 1 clock. Call the poll function in a tight loop about every 100 µs. Delay calls or long serial output can lose a frame or a repeat. The example prints only the address bytes, command, and event type to minimize the gap.

[Native Pascal example](../../examples/circuit/atmega328p/uno-kit-infrared.p) · [Native CrispBASIC example](../../examples/circuit/atmega328p/uno-kit-infrared.bas)

| Pascal | CrispBASIC | Result |
| --- | --- | --- |
| `ClIrNecBegin(11)` | `FNCircuitIrNecBegin(11)` | `0` on startup, `-1` for an invalid pin or unsuitable timer. |
| `ClIrNecPoll` | `FNCircuitIrNecPoll` | `0` no new event, `1` command, `2` repeat, `-1` rejected capture, `-2` receiver inactive. |
| `ClIrNecAddressByte(0)` | `FNCircuitIrNecAddressByte(0)` | Low address byte. Pass `1` for the high byte. |
| `ClIrNecCommand` | `FNCircuitIrNecCommand` | Command byte, `0`–`255`. |
| `ClIrNecExtended` | `FNCircuitIrNecExtended` | `1` for extended NEC, `0` for standard NEC. |
| `ClIrNecEnd` | `FNCircuitIrNecEnd` | Stop polling and clear the cached event. |

Cache accessors return `-1` until a valid event has arrived. POWER appears as `0/0 69 1` for a new press and `0/0 69 2` for a repeat. These are native firmware operations for the Uno R3.

Use the [native kit build commands](../uno-kit-native.md#build-and-run) with
`uno-kit-infrared.bas` or `uno-kit-infrared.p` as the program. The optional
simavr replay sends digital NEC pulses into D11 and checks the UART results.

```sh
cc tests/uno-kit-infrared-native.c $(pkg-config --cflags --libs simavr libelf) \
  -o /tmp/crisp-nec-replay
/tmp/crisp-nec-replay /tmp/crisp-ir-basic/uno-kit-infrared.hex
```

## Send NEC from an Uno or classic Nano

Connect **D3 → 1 kΩ → IR LED anode**, then connect the cathode to **GND**.
The [Circuit Designer bench](../../examples/circuit/elegoo-uno-kit/infrared-send-uno.json)
models the LED load and lets you probe D3. The IR LED is a separate component
from the kit receiver. To receive across the bench, aim the LED at the
AX-1838HS on a second board wired as described above.

| Route | Example |
| --- | --- |
| Arduino AVR | [KitInfraredSend](../../bindings/arduino/examples/KitInfraredSend/KitInfraredSend.ino) uses `Crisp::NecSender` from `CrispNecSender.h`. Call `send(address, command, extended)` or `sendRepeat()`. |
| ACK C, ACK Pascal, CrispBASIC and CrispLogo | [ACK C](../../examples/circuit/atmega328p/uno-kit-infrared-send.c), [ACK Pascal](../../examples/circuit/atmega328p/uno-kit-infrared-send.p), [CrispBASIC](../../examples/circuit/atmega328p/uno-kit-infrared-send.bas), [CrispLogo](../../examples/circuit/atmega328p/uno-kit-infrared-send.lgo). Use the native `infrared-tx` provider profile for ACK and CrispLogo. |
| Portable C for another MCU | Link `c/core/ir_nec_encode.c` and pass a caller-owned array to `crisp_ir_nec_encode` or `crisp_ir_nec_encode_repeat`. The output is 67 or 3 alternating mark/space durations in microseconds. Emit each mark with the board's PWM peripheral and hold the LED off during each space. |

The native functions `IrNecSend(low, high, command, extended)` and
`IrNecSendRepeat()` use the usual language prefixes. Supply both address
bytes explicitly. For standard NEC, set `extended` and `high` to 0.
Extended NEC accepts addresses whose high byte differs from the inverse
of the low byte. Receivers identify an inverse byte pair as standard NEC.
The senders return 0 after transmitting, −1 for invalid arguments and −2
if Timer 2 is unavailable.

The sender borrows Timer 2 during each blocking call and leaves D3 low
between calls. Leave D3, Timer 2 PWM and Timer 2 interrupts free while
sending. Each short repeat is a separate call. Schedule it about 110 ms
after the previous frame starts. Keep interrupt handlers shorter than one
26.5 µs carrier cycle to avoid stretching pulse timings.
[NEC protocol reference](https://www.nxp.com/docs/en/application-note/AN4152.pdf)

The examples send address `0x00`, command `0x45`, a short repeat, then
extended address `0x1234`, command `0xa5`. The UART reports `0` on success
at 9600 baud. The replay measures the carrier and checks every mark and
space. Append `normal /path/to/bw-board` to also use a wired LED model.

```sh
node tools/test-uno-kit-ir-transmit-avr.mjs firmware.hex /path/to/avr8js/package.json
```

## Send from Python on Pico or ESP32

Copy [`ir_nec.py`](../../bindings/micropython/ir_nec.py) alongside the
MicroPython script, or into `CIRCUITPY/lib` for CircuitPython. Connect the
output pin through 1 kΩ to the IR LED anode. Connect its cathode to GND.

| Runtime | LED output | Example |
| --- | --- | --- |
| MicroPython 1.26 on an original Pico | GP3 | [Pico sender](../../examples/circuit/elegoo-uno-kit/micropython_pico_nec_send.py). PIO state machine 0 clocks the carrier bits and DMA keeps its FIFO fed. |
| MicroPython 1.26 on ESP32 | GPIO4 | [ESP32 sender](../../examples/circuit/elegoo-uno-kit/micropython_esp32_nec_send.py). RMT channel 0 emits a 38 kHz carrier on each mark. |
| CircuitPython on Pico | GP3 | [Pico sender](../../examples/circuit/elegoo-uno-kit/circuitpython_pico_nec_send.py). Save as `code.py`. `PulseOut` generates the carrier and mark/space envelope. |

`encode(address, command, extended=False)` returns unsigned microsecond
durations, and `encode_repeat()` returns the three durations for a hold
repeat. The three scripts send the same frames as the Uno examples. Reserve
the selected output peripheral while sending. Host checks verify the data
and Pico carrier words. Verify the waveform and reception on the board you
use. [MicroPython Pico DMA](https://docs.micropython.org/en/v1.26.0/library/rp2.DMA.html) · [MicroPython ESP32 RMT](https://docs.micropython.org/en/v1.26.0/library/esp32.html#rmt) · [CircuitPython PulseOut](https://docs.circuitpython.org/en/stable/shared-bindings/pulseio/index.html#pulseio.PulseOut)
