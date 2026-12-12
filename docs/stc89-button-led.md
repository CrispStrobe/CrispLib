# STC89C52RC button and LED in ACK Pascal

The [Pascal program](../examples/circuit/stc89/button-led.p) runs directly
on the STC89C52RC CPU simulator at 22.1184 MHz. It samples the button
about once per millisecond and changes the LED after five consecutive
equal samples. This pilot uses Turbo51's absolute pin declarations.
The STC89 provider for the named CrispLib API is a separate milestone.

## Wiring

- Power the MCU and circuit at 5 V with a common ground.
- Connect P1.0 to 5 V through 10 kΩ and to ground through the button.
- Connect 5 V through 330 Ω to the LED anode. Connect its cathode to P1.7.
- Timer 0 uses the default 12-clock machine cycle. The LED turns on when
  P1.7 sinks current.

## Build and replay

Build ACK for the `stc89` platform and set `ACKDIR` to its staging tree.
Copy `button-led.p` into a build directory and run the following there.

```sh
"$ACKDIR/bin/ack" -mstc89 -O -Rpc-T -o button-led.ihx button-led.p
node /path/to/CrispLib/examples/circuit/stc89/replay.mjs \
  /path/to/bw-board /path/to/emu8051.js button-led.ihx
```

The runner uses `emu8051.wasm` next to `emu8051.js`. It builds the wired
fixture with bw-board, loads the Intel HEX image, presses and releases
the button, and measures the LED current. It checks that 2 ms of a new
input leaves the LED as it was and that the new state takes effect
within 8 ms of the transition.

## Simulator result

| Action | P1.0 | LED current |
| --- | ---: | ---: |
| Reset with button open | 5.000 V | 0.000 mA |
| Press for 2 ms | 0.000 V | 0.000 mA |
| Hold for a further 6 ms | 0.000 V | 8.871 mA |
| Release for 2 ms | 5.000 V | 8.871 mA |
| Leave open for a further 6 ms | 5.000 V | 0.000 mA |

ACK compiler and runtime revision
`1f67e15f3`. bw-board revision `1732efc66d93919d5079f5d321301d58312ecdbd`.
The emu8051 WebAssembly image came from Brickwright revision
`b617a62fb2bf329095ee42b43e45a7a7978ac4a7` and had SHA-256
`013f7498fee877751be39ebe82129609916b1a57d39660905794bd392a3b0c7f`.
The firmware occupies code addresses `0x0000–0x0186`. Its Intel HEX file
had SHA-256 `29aa6e47dbf1f898d95e2a932916e2cecce5969ef80a8ca721f614f3ddb979f2`.
