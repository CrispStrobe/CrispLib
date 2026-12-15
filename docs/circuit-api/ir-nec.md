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
