# nRF24L01+ on two Uno boards

CrispLib's [nRF24L01+ driver](../../../include/crisp/nrf24.h) uses the existing
CrispLib SPI bus contract and two additional callbacks for CE and delays.
It uses fixed payloads, a five-byte address and 1 Mbps. Both nodes must use
the same channel, address and payload size. Receive returns 1 for a packet
and 0 for an empty FIFO.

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

## Verify the acknowledged link in bw-board

Build the [native Uno sender and receiver](../../../docs/uno-kit-native.md) and
provide both HEX files to the paired replay. It checks five retries and MAX_RT
while the receiver is absent, then checks that the receiver reads byte 14.

```sh
node tools/test-uno-kit-nrf24-paired.mjs /path/to/bw-board sender.hex receiver.hex
```
