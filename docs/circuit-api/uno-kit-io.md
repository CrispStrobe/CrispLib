# Uno kit buzzers, relay, and internal EEPROM

Open [KitOutputs](../../bindings/arduino/examples/KitOutputs/KitOutputs.ino) or
[KitEeprom](../../bindings/arduino/examples/KitEeprom/KitEeprom.ino) in Arduino IDE.
The [native Uno guide](../uno-kit-native.md) has the Pascal and CrispBASIC versions,
including the `signals` and `eeprom` build profiles.

## Buzzers and relay

| Output | Example wiring | What to call |
| --- | --- | --- |
| Active buzzer | Signal D6, supply and ground as marked. Match the module's polarity. | `BuzzerBegin(6, 1)` selects active-high. `BuzzerSet(1)` sounds the buzzer, and `BuzzerSet(0)` or `BuzzerSilence` stops it. |
| Passive buzzer | Signal D5, ground shared. Use the driver circuit specified for the buzzer if it needs more current than a GPIO pin can supply. | `BuzzerBegin(5, 1)`, then `BuzzerTone(1000, 60)` for a 1 kHz note lasting 60 ms. Native bounds are 20–5000 Hz and 1–2000 ms. |
| Bare 5 V relay | D8 drives a transistor, with a flyback diode across the coil, a shared ground and a pull-down on an active-high driver input. Use low-voltage contacts for the lesson. | `RelayBegin(8, 1)`, `RelaySet(1)` and `RelaySet(0)` switch it. `RelayPulse(50)` turns it on for 50 ms then off. Use `RelayBegin(8, 0)` with an active-low driver and an external pull-up. |

Native `Begin` sets the inactive level before enabling the output. The
external pull resistor holds that level during reset. The Arduino sketch uses
`digitalWrite`, `tone` and `noTone`. Native timed calls block while running and
leave the output inactive afterward. They return `0` on success, `-1` for
configuration errors or `-2` if the timer stalls. Run the example on its own
pin map. [Arduino `tone()` reference](https://docs.arduino.cc/language-reference/en/functions/advanced-io/tone/)

## Internal EEPROM

The Uno R3 stores 1,024 bytes in its ATmega328P EEPROM. It needs no wiring.
`KitEeprom` reserves byte 1023 for the value `7`. It reads and prints the old
value, calls Arduino `EEPROM.update`, then prints the stored value. Press
Reset to see it persist. Use a different address if byte 1023 is already used
by another program on the board. [Arduino EEPROM library](https://docs.arduino.cc/learn/built-in-libraries/eeprom/)

In native programs, use `UnoEepromLength` to find the capacity,
`UnoEepromRead(address)` to get a byte, and `UnoEepromUpdate(address, byte)`
to update it. Addresses run from zero through 1023 and values from zero
through 255. An update returns `1` when a byte was programmed and verified,
`0` when the same byte was already stored, `-1` for bad arguments, `-2` on a
controller timeout, or `-3` if readback differs. The sample writes the same
value twice so the second update exercises the skipped-write path.
