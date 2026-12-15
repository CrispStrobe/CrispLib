# Rotary encoder with edge capture

The ELEGOO lesson 3.8 encoder module has CLK, DT and an active-low switch.
The three examples below count the quadrature transitions between
foreground reads and debounce the switch in the main loop.

| Route | CLK | DT | SW | Example |
| --- | --- | --- | --- | --- |
| Native Uno R3 or classic Nano | D10 | D11 | D12 | [C](../atmega328p/uno-kit-encoder-capture.c), [Pascal](../atmega328p/uno-kit-encoder-capture.p), [CrispBASIC](../atmega328p/uno-kit-encoder-capture.bas), [CrispLogo](../atmega328p/uno-kit-encoder-capture.lgo), [ACK BASIC](../atmega328p/uno-kit-encoder-capture-ack.bas), [Cowgol](../atmega328p/uno-kit-encoder-capture.cow) |
| Arduino IDE on Uno R3 | D2 | D3 | D4 | [KitEncoderCapture](../../../bindings/arduino/examples/KitEncoderCapture/KitEncoderCapture.ino) |
| MicroPython or CircuitPython on Pico | GP10 | GP11 | GP12 | [python_encoder_capture.py](python_encoder_capture.py) with [rotary_encoder.py](../../../bindings/micropython/rotary_encoder.py) |

Use the module's `+` and GND markings. Power the kit module from 5 V with
the Uno or from 3V3 with the Pico, and connect ground to the controller.
Check the rating before using a different breakout. The native pin map
keeps D2–D9 available for the keypad. SPI peripherals also use D10–D12
on the Uno, so use the examples' separate pin maps when moving between them.
[ELEGOO kit tutorials](https://de.elegoo.com/blogs/arduino-projects/elegoo-uno-r3-project-the-most-complete-starter-kit-tutorial) · [ATmega328P pin functions](https://docs.arduino.cc/resources/datasheets/ATmega328P-datasheet.pdf#page=65)

## Native Uno and classic Nano

Use the [native kit build commands](../../../docs/uno-kit-native.md) with
profile `encoder` for all six languages. This profile
links the PCINT0 vector and handler. Open the serial monitor at 9600 baud,
turn the dial and press its switch.

| Call | What it does |
| --- | --- |
| `EncoderBegin(edges)` | Zero the count and configure the GPIO. Choose 1, 2 or 4 transitions per detent. |
| `EncoderCapture(1)` | Start counting edges with the Port B pin-change interrupt. Returns `-1` if capture is unavailable or the group is occupied. |
| `EncoderPosition` | Read the signed 16-bit count. It saturates at −32768 and 32767. |
| `EncoderPoll` | Service switch debounce and report the sign of the position change since the preceding capture-mode poll. |
| `EncoderButton` | Read the debounced switch, 1 for pressed and 0 for released. |
| `EncoderReset(position)` | Set the count and discard a partial detent. |
| `EncoderCapture(0)` | Release the pin-change group and resume foreground polling. |

Use the `FNCircuit` prefix in CrispBASIC and `Cl` in Pascal. In C use
`clencoderbegin`, `clencodercapture` and the other lowercase names
in `crisp/uno_kit_controls.h`. The Logo example uses the standalone
controls service table.

Call capture from foreground code. Enabling capture enables AVR interrupts.
Keep interrupt-disabled operations short enough for the handler to sample
each transition. Edges can merge while interrupts are masked. The switch
remains a polled input. Read position to get the net count even when several
detents occur between polls. The standalone ACK profile provides only the
PCINT0 handler, so leave other interrupt sources disabled in that image.
[ATmega328P pin-change interrupts](https://docs.arduino.cc/resources/datasheets/ATmega328P-datasheet.pdf#page=49)

## Arduino IDE and Pico

In Arduino use `Crisp::InterruptEncoder encoder(2, 3)` and
`encoder.begin(4)`. Read `encoder.position()`, use `encoder.reset()`
to zero it, or call `encoder.end()` to release the two interrupts.
The sketch takes both external interrupt slots on the Uno and reads SW
separately. [Arduino interrupt reference](https://docs.arduino.cc/language-reference/en/functions/external-interrupts/attachInterrupt/)

On MicroPython the example hooks both edges using `Pin.irq` and the
`QuadratureEncoder` counter. Its `read_state` callback returns CLK in bit 0
and DT in bit 1. Keep that callback allocation-free in a hard IRQ and mask
interrupts if resetting the counter while it is active. On CircuitPython,
`rotaryio.IncrementalEncoder` maintains the count. Both use the same
software switch debounce and start with four transitions per detent.
[MicroPython IRQ rules](https://docs.micropython.org/en/latest/reference/isr_rules.html) · [CircuitPython rotaryio](https://docs.circuitpython.org/en/latest/shared-bindings/rotaryio/index.html)
