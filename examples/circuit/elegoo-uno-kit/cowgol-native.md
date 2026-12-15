# Cowgol on the Uno R3 and classic Nano

These examples build to AVR firmware for a 16 MHz ATmega328P. Use the
Cowgol Cgen bootstrap from a local Cowgol checkout and AVR GCC. Each example
uses the same pin connections and native device implementation as its C and
Pascal counterparts.

| Example | Provider | What to expect |
| --- | --- | --- |
| [MAX7219 chain](../atmega328p/uno-kit-max7219-chain.cow) | `max7219` | Two matrices display different patterns. The [wiring and control guide](max7219-chain-native.md) also explains the serial results. |
| [LCD1602 entry modes](../atmega328p/uno-kit-lcd-entry.cow) | `controls` | The two rows settle on `ABCDE` and `123 !` after writes in both directions and a return Home. |
| [Keypad hold](../atmega328p/uno-kit-inputs-hold.cow) | `controls` | The serial monitor reports debounced presses as `K` and holds as `H`. The polling encoder uses `E` for position and `S` for the switch. |
| [Encoder capture](../atmega328p/uno-kit-encoder-capture.cow) | `encoder` | The serial monitor reports position and switch events while interrupts capture movement during foreground waits. |

See the [native Uno kit guide](../../../docs/uno-kit-native.md) for LCD,
keypad and encoder wiring. Open a serial monitor at 9600 baud for the
keypad, encoder and matrix examples.

## Build and upload

Set `COWGOL_SOURCE` to the Cowgol checkout. AVR GCC and `avr-objcopy` must
be on your `PATH`, or set `AVR_CC` and `AVR_OBJCOPY` to the tools. Run from
the CrispLib checkout.

```sh
tools/build-uno-kit-cowgol.sh examples/circuit/atmega328p/uno-kit-lcd-entry.cow out/cowgol controls
tools/build-uno-kit-cowgol.sh examples/circuit/atmega328p/uno-kit-inputs-hold.cow out/cowgol controls
tools/build-uno-kit-cowgol.sh examples/circuit/atmega328p/uno-kit-encoder-capture.cow out/cowgol encoder
tools/build-uno-kit-cowgol.sh examples/circuit/atmega328p/uno-kit-max7219-chain.cow out/cowgol max7219
```

Upload the named `.hex` file from the output directory using your usual Uno
or Nano uploader. The shared Cgen bootstrap cache defaults to `.cowgol-tools`
in that directory. Set `COWGOL_BUILD_DIR` to use an existing cache built with
the same host compiler.

## Use the bindings in your own program

Include `cowgol.coh` and one or more headers from `bindings/cowgol/cgen`.
Include `uno-kit-controls.coh` for `ParallelLcd…`, `Keypad…` and `Encoder…`,
or `uno-kit-max7219.coh` for `Max7219…`. Add `uno-kit-console.coh` for
`KitPut`, `KitPrint` or `KitWait`. For example, after a successful
`ParallelLcdBegin()`, `ParallelLcdText("Ready", 5)` writes five bytes from
the literal to the LCD. `Max7219Pixel(1, 0, 0, 1)` lights the first logical
pixel on matrix 1 after a successful `Max7219Begin(2, 4)`.

These bindings use signed `int16` arguments and results for Uno status and
position values. Drawing calls return `0` on success and a negative status
on error. Check setup before using a device. `EncoderCapture(1)` enables
interrupt capture in the `encoder` provider. Call `EncoderPoll()` to report
the direction of the net change and debounce the switch.
