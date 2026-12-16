# nRF24L01+ on two Uno boards

CrispLib's [nRF24L01+ driver](../../../include/crisp/nrf24.h) uses the existing
CrispLib SPI bus contract and two additional callbacks for CE and delays.
It starts in fixed-payload mode with a five-byte address and 1 Mbps. Both
nodes must match channel, address and payload configuration. In fixed mode,
receive returns 1 for a packet and 0 for an empty FIFO.

Automatic acknowledgement is off after initialization. For an acknowledged
link, call `crisp_nrf24_set_auto_ack(&radio, 1, 5, 4000)` after init on both
nodes, before starting to listen. This permits five retransmissions
spaced by 4 ms. Valid retry counts are 0–15. Valid delays are 250–4000 µs
in 250 µs increments. With ACK on, send returns 0 when the peer radio
acknowledges and −4 when it reaches the retry limit. With ACK off, success
reports local transmission. In either mode, −3 reports a polling timeout.

Arduino's `Crisp::RF24` wrapper offers `radio.setAutoAck()`, which selects
three retries spaced by 750 µs. Pass `false` to disable acknowledgements.
[Arduino RadioLink sketch](../../../bindings/arduino/examples/RadioLink/RadioLink.ino)

Connect CE to D9, CSN to D10, MOSI to D11, MISO to D12, and SCK to D13.
Use a stable 3.3 V radio supply, local decoupling, and a common ground
between each Uno and its own radio. The receiver drives a suitable
separately powered H-bridge on D4 enable and D5/D6 direction.

Compile the sender and receiver from the same directory as this guide.
The receiver stops after approximately 400 ms without a valid command.

```sh
avr-gcc -mmcu=atmega328p -Os -I../../../include uno.c ../../../c/core/nrf24.c -o sender.elf
avr-gcc -mmcu=atmega328p -Os -DRF24_RECEIVER=1 -I../../../include uno.c ../../../c/core/nrf24.c -o receiver.elf
avr-objcopy -O ihex -R .eeprom sender.elf sender.hex
avr-objcopy -O ihex -R .eeprom receiver.elf receiver.hex
```

This example matches the channel and one-byte packet format in Brickwright’s
**Two Arduinos and an RF24 motor link** Circuit lesson and uses ACK off.

## Send variable-length packets

Enable ACK on both peers. Then call
`crisp_nrf24_set_dynamic_payloads(&radio, 1)` on each while in standby.
The same `crisp_nrf24_send` accepts a payload of 1–32 bytes for each call.
The receiver calls `crisp_nrf24_receive_dynamic(&radio, buffer, capacity)`.

| Result | Meaning |
| --- | --- |
| 1–32 | Packet length in bytes |
| 0 | Receive FIFO is empty |
| −5 | Buffer is too small. The head packet stays queued. |
| −6 | Invalid width reported by the radio. The receive FIFO was flushed. |

Switching modes clears both FIFOs. Disable dynamic mode in standby before
turning ACK off.

- **Arduino.** `radio.setAutoAck()`, then `radio.setDynamicPayloads()`.
  Use `send(bytes, size)` and `receivePacket(bytes, capacity)`. The
  [RadioPackets sketch](../../../bindings/arduino/examples/RadioPackets/RadioPackets.ino)
  alternates between 1 and 32 bytes.
- **ACK Pascal and CrispBASIC.** Enable `Nrf24Dynamic(1)` after ACK, using
  the language's usual prefix. Stage bytes with `Nrf24Write` and send
  them with `Nrf24TransmitBytes(length)`. After `Nrf24Poll` returns 1,
  use `Nrf24Length` and `Nrf24Byte(index)` before the next poll.
  [ACK Pascal sender](../atmega328p/uno-kit-nrf24-packets-send.p) · [CrispBASIC receiver](../atmega328p/uno-kit-nrf24-packets-receive.bas)
- **ACK C and CrispLogo.** Both examples use the native Uno `nrf24`
  build profile. [ACK C sender](../atmega328p/uno-kit-nrf24-packets-send.c) · [CrispLogo receiver](../atmega328p/uno-kit-nrf24-packets-receive.lgo)

## Verify the acknowledged link in bw-board

Build the [native Uno sender and receiver](../../../docs/uno-kit-native.md) and
provide both HEX files to the paired replay. It checks five retries and MAX_RT
while the receiver is absent, then checks that the receiver reads byte 14.

```sh
node tools/test-uno-kit-nrf24-paired.mjs /path/to/bw-board sender.hex receiver.hex
```

For the variable-length examples, add `dynamic` after the receiver HEX.
The replay checks that the receiver reports `1 14 14` and `32 71 102`.

## Send from MicroPython on Pico or ESP32

Copy [`nrf24.py`](../../../bindings/micropython/nrf24.py) and
[`micropython_packets.py`](micropython_packets.py) to each board. Set
`BOARD` to `"pico"` or `"esp32"` and set `RECEIVER = True` on one
board. The example uses these pins on a Pico or original ESP32.

| Radio | Pico | Original ESP32 |
| --- | --- | --- |
| CE | GP20 | GPIO27 |
| CSN | GP17 | GPIO25 |
| SCK | GP18 | GPIO18 |
| MOSI | GP19 | GPIO23 |
| MISO | GP16 | GPIO19 |
| VCC and GND | Regulated 3.3 V and GND | Regulated 3.3 V and GND |

Place the decoupling capacitor close to the radio. Keep IRQ disconnected
for this polling example. Both peers use channel 76 and the same five-byte
address. The receiver prints `1 14 14` and `32 71 102`. With
`DYNAMIC = False` on both peers the example sends only the one-byte packet.
[MicroPython Pico SPI](https://docs.micropython.org/en/v1.26.0/rp2/quickref.html#hardware-spi-bus) · [MicroPython ESP32 SPI](https://docs.micropython.org/en/v1.26.0/esp32/quickref.html#hardware-spi-bus)

Use `NRF24(spi, csn.value, ce.value, auto_ack=True, dynamic_payloads=True)`
with initialized mode-0 SPI and output pins. Use `listen()` to receive and
`listen(False)` to return to standby. `send(payload)` returns `True` for
TX success and `False` after exhausting the ACK retries. With ACK off,
TX success reports local transmission.

`receive()` returns the packet as `bytes` or `None` if the FIFO is empty.
`receive(capacity)` leaves the packet queued when it raises `ValueError`
for a small buffer. A corrupt width clears the FIFO and raises `OSError`.
Use `set_auto_ack(retries=5, retry_delay_us=4000)` or
`set_dynamic_payloads()` while in standby to change those settings.

The replay runs the Python driver against bw-board's wired nRF24L01+ model.
Add the native sender and receiver HEX files as shown to exercise both
directions with Uno firmware.

```sh
node tools/test-nrf24-python-bw-board.mjs /path/to/bw-board uno-sender.hex uno-receiver.hex
```
