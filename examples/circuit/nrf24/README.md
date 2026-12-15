# nRF24L01+ on two Uno boards

CrispLib's [nRF24L01+ driver](../../../include/crisp/nrf24.h) uses the existing
CrispLib SPI bus contract and two additional callbacks for CE and delays.
It uses fixed payloads, a five-byte address, 1 Mbps and no automatic
acknowledgements. TX success means the radio transmitted the packet.
Receive returns 1 for a packet and 0 for an empty FIFO.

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
**Two Arduinos and an RF24 motor link** Circuit lesson.
