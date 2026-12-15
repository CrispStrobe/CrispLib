# NEC infrared remote receiver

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
