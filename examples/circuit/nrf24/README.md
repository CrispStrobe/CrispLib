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

## Replay the Gallery packet queue on Pico or ESP32

Copy [`nrf24.py`](../../../bindings/micropython/nrf24.py) and
[`micropython_network.py`](micropython_network.py) to each board. Set
`BOARD` on each board and set `RECEIVER = True` on the board you will start
first. A Pico and an original ESP32 can use the same packet format.

| Radio terminal | Pico | Original ESP32 |
| --- | --- | --- |
| CE | GP20 | GPIO16 |
| CSN | GP17 | GPIO5 |
| SCK | GP18 | GPIO18 |
| MOSI | GP19 | GPIO23 |
| MISO | GP16 | GPIO19 |
| VCC and GND | Regulated 3.3 V and GND | Regulated 3.3 V and GND |

The ESP32 CE and CSN assignments in this example match the Brickwright
circuit. Leave IRQ disconnected for polling. Use the same supply and
decoupling arrangements as in the packet example above.
[Brickwright RF24 circuits](https://github.com/CrispStrobe/brickwright/tree/6ca8d946db0bc3b6b226e398e692cde93ceacae5/overlay/scratch-gui/examples/rf24-arduino-motor)

Run `micropython_network.py` on the receiver. After it prints
`Ready on pipe 2`, start the sender within about 30 seconds. Both
programs finish after one exchange. The example reports the result on
the serial console and leaves the motor pins alone.

| Sender | Receiver |
| --- | --- |
| `ACK 2A2B2C` | `RX 2 0E`, then `RX 2 0F01` |

Both radios use channel 76, 1 Mbps, 16-bit CRC and four-byte addresses.
The sender queues an acknowledged packet followed by a NO_ACK packet.
The receiver preloads the ACK reply on pipe 2. The wired replay uses
the example's setup, send and receive functions with the actual
CrispLib driver.

```sh
node tools/test-nrf24-python-bw-board.mjs /path/to/bw-board
```

## Run the packet queue on CircuitPython

Use a Raspberry Pi Pico with the Pico wiring in the preceding table.
Copy [`nrf24.py`](../../../bindings/micropython/nrf24.py),
[`nrf24_circuitpython.py`](../../../bindings/circuitpython/nrf24_circuitpython.py),
and [`micropython_network.py`](micropython_network.py) to `CIRCUITPY/lib`.
Copy [`circuitpython_network.py`](circuitpython_network.py) to
`CIRCUITPY/code.py`. Use the same receiver-first setup and expected
serial output above. Either end can use MicroPython or CircuitPython.

For your own application, pass an existing `busio.SPI` and two
`digitalio.DigitalInOut` objects to
`nrf24_circuitpython.open_radio(spi, csn, ce, channel=76, auto_ack=True)`.
The returned `NRF24` supports the same packet calls as MicroPython.
The adapter releases SPI after every command, including after a transfer
error. Bus contention raises `OSError`. Your application owns the bus
and pins and closes them after calling `radio.power_down()`.
[CircuitPython SPI](https://docs.circuitpython.org/en/latest/shared-bindings/busio/index.html#busio.SPI) · [CircuitPython DigitalInOut](https://docs.circuitpython.org/en/latest/shared-bindings/digitalio/index.html#digitalio.DigitalInOut)

The wired replay runs each CircuitPython transport role against a
MicroPython peer and checks SPI lock and chip-select cleanup after a
transfer failure.

## RF24 1.4.8 compatibility

The comparison uses the RF24 1.4.8 Arduino library and the nRF24L01+
register specification. CrispLib's original single-peer calls still work.
Use [RadioNetwork](../../../bindings/arduino/examples/RadioNetwork/RadioNetwork.ino)
for four-byte addressing, pipe 2, ACK payloads, and mixed acknowledged
and NO_ACK sends. The example uses D9–D13 with the wiring above.
[RF24 class reference](https://nrf24.github.io/RF24/classRF24.html) · [Nordic register and packet specification](https://devzone.nordicsemi.com/cfs-file/__key/communityserver-discussions-components-files/4/nRF24L01P_5F00_PS_5F00_v1.0.pdf)

| RF24 capability | CrispLib Arduino | CrispLib MicroPython |
| --- | --- | --- |
| Six receive pipes and sender address | `openReadingPipe`, `openWritingPipe`, `receiveFrom` | `open_reading_pipe`, `open_writing_pipe`, `receive_from` |
| 3-, 4- and 5-byte addressing | `setAddressWidth` | `set_address_width` |
| Fixed and dynamic widths | `setPayloadSize`, `setDynamicPayloads`, `receivePacket` | `set_payload_size`, `set_dynamic_payloads`, `receive` |
| Per-pipe auto-ACK, retries and selective NO_ACK | `setPipeAutoAck`, `setRetries`, `setDynamicAck`, `sendNoAck` | `set_pipe_auto_ack`, `set_auto_ack`, `set_dynamic_ack`, `send(no_ack=True)` |
| ACK payloads | `setAckPayloads`, `writeAckPayload`, `receiveFrom` | `set_ack_payloads`, `write_ack_payload`, `receive_from` |
| Channel, 250 kbps/1 Mbps/2 Mbps, transmit power, CRC | `setChannel`, `setDataRate`, `setPALevel`, `setCRCLength` | `set_channel`, `set_data_rate`, `set_pa_level`, `set_crc_length` |
| Power, FIFO, IRQ, retry count and RPD | `powerUp`, `powerDown`, `fifoStatus`, `flushTx`, `flushRx`, `maskIRQ`, `whatHappened`, `getARC`, `testRPD` | `power_up`, `power_down`, `fifo_status`, `flush_tx`, `flush_rx`, `mask_irq`, `interrupt_status`, `retry_count`, `test_rpd` |
| Queued TX, nonblocking start, retry and standby | `startWrite`, `startFastWrite`, `writeFast`, `writeBlocking`, `reUseTX`, `txStandBy` | `queue`, `start_tx`, `tx_status`, `tx_standby`, `abort_tx` |
| Constant carrier and device query | `startConstCarrier`, `stopConstCarrier`, `isChipConnected`, `isPVariant`, `printDetails` | Constant carrier and register dump remain open. |

Set the address width before opening the pipes. Pipes 2–5 each supply the
first address byte and inherit the remaining bytes from pipe 1. Keep both
peers on the same channel, rate and CRC. With dynamic lengths and ACK data,
enable auto-ACK on the addressed pipe. Choose a retransmit delay that fits
the packet size and rate. A 750 µs delay is appropriate for the example's
short 2 Mbps ACK.

`Crisp::RF24::begin()` starts at channel 76 with a 32-byte fixed payload and
auto-ACK enabled. The explicit `begin(channel, address, payloadSize)` keeps
the CrispLib single-peer defaults. The RF24 1.4.8 pretty-print and encoded
diagnostic layouts remain specific to that library. The native Uno bindings
provide the blocking network calls below.

The `network` replay accepts the sender and receiver HEX files from
`RadioNetwork`. The external [RF24 peer fixture](../../../tests/fixtures/arduino/rf24-upstream-peer/rf24-upstream-peer.ino)
can replace either end when compiled with RF24 1.4.8 installed separately.
Set the `receiver` constant to match the role in each sketch.

```sh
node tools/test-uno-kit-nrf24-paired.mjs /path/to/bw-board sender.hex receiver.hex network
```

The sender reports `ACK 42 43 44`, `NO_ACK 15` and `FIFO 16 17`. The
receiver reports all three packets on pipe 2. Physical RF range,
interference and carrier measurements need a hardware bench.


## Exchange acknowledged packets across native Uno receive pipes

The same D9–D13 wiring works with a classic Nano. The two addresses use
four bytes and share bytes 1–3. This follows the radio's rule for pipes
2–5. The bench uses channel 42, 2 Mbps and 16-bit CRC.

| Role | Example |
| --- | --- |
| Sender | [ACK Pascal](../atmega328p/uno-kit-nrf24-network-send.p) · [ACK C](../atmega328p/uno-kit-nrf24-network-send.c) |
| Receiver | [CrispBASIC](../atmega328p/uno-kit-nrf24-network-receive.bas) · [CrispLogo](../atmega328p/uno-kit-nrf24-network-receive.lgo) |

Use the [native Uno build commands](../../../docs/uno-kit-native.md) and
select the `nrf24-network` ACK profile for Pascal or C, and the `nrf24`
profile for CrispLogo. The ordinary CrispBASIC command includes the driver.

| To | Call |
| --- | --- |
| Set the address width and RF settings | `Nrf24AddressWidth(4)` and `Nrf24Radio(2000, 1, 16)` select the width, kbps, PA level and CRC bits. |
| Apply a staged address | Set address bytes with `Nrf24AddressByte(index, byte)`. Use `Nrf24OpenTx` for the sender or `Nrf24OpenPipe(pipe)` for the receiver. |
| Configure acknowledgements | Set retry count and delay with `Nrf24AutoAck` first. Use `Nrf24NetworkAck(ackMask, dynamicMask, ackPayload, noAck)` to set the final pipe masks and features. The receiver uses `(6, 6, 1, 1)` for pipes 1 and 2. |
| Queue a reply | Stage bytes with `Nrf24Write` and call `Nrf24WriteAck(pipe, length)`. Queue a replacement for each packet that needs reply data. |
| Receive a packet or reply | After `Nrf24Poll` returns 1, use `Nrf24Pipe`, `Nrf24Length` and `Nrf24Byte(index)`. The sender's ACK payload arrives on pipe 0. |
| Send one packet without requiring an ACK | Stage bytes, then call `Nrf24TransmitNoAck(length)`. |

The ACK network profile uses `Nrf24NetworkAck` for dynamic payload
configuration. The `nrf24` ACK profile keeps `Nrf24Dynamic` and the
original pipe-0 interface. See the [flat declarations](../../../include/crisp/uno_kit_nrf24.h)
for statuses and the [Logo dispatcher](../../../c/ports/atmega328p/uno-kit-nrf24-logo.c)
for service numbers.

```sh
node tools/test-uno-kit-nrf24-paired.mjs /path/to/bw-board sender.hex receiver.hex native-network
```

The sender prints the ACK bytes `42 43 44`, then `15` and `2`. The
receiver prints `2 14`, `2 15` and `1 16 17`. The replay checks the
radio masks, channel, data rate and FIFO pipe numbers as well as serial
output.


## Queue and retry a batch

Each radio has three hardware TX slots. The queue retains packet order
when automatic retries run out. Start the drain again when the peer is
ready, or abort to discard the remaining packets. Keep the same TX
configuration while the batch is pending.

| Operation | MicroPython | Native Uno |
| --- | --- | --- |
| Stage one packet | `queue(payload, no_ack=False)` returns `False` when full. | Use `Nrf24Write` and `Nrf24Queue(size, noAck)`. Status −7 means full. |
| Start or retry the drain | `start_tx()` | `Nrf24StartTx` |
| Poll completion | `tx_status()` returns `None` while pending, `True` when drained or `False` after MAX_RT. | `Nrf24TxStatus` returns 0 while pending, 1 when drained or −4 after MAX_RT. |
| Wait or discard | `tx_standby(timeout_us)` waits with a timeout. `abort_tx()` clears the queue. | Poll with an application deadline and call `Nrf24AbortTx` to discard the queue. |

On Pico or ESP32, set `QUEUED = True` on the sender in
[the MicroPython example](micropython_packets.py). The receiver uses its
ordinary polling loop. `send()` replaces any queued packets.

For a pair of Unos or classic Nanos, use the D9–D13 wiring above. Build
an [ACK Pascal](../atmega328p/uno-kit-nrf24-queue-send.p),
[ACK C](../atmega328p/uno-kit-nrf24-queue-send.c),
[CrispBASIC](../atmega328p/uno-kit-nrf24-queue-send.bas) or
[CrispLogo](../atmega328p/uno-kit-nrf24-queue-send.lgo) sender. Use the
`nrf24-queue` ACK profile, the regular CrispBASIC command or the `nrf24`
CrispLogo profile. Run the fixed-packet [CrispBASIC receiver](../atmega328p/uno-kit-nrf24-receive.bas)
or [CrispLogo receiver](../atmega328p/uno-kit-nrf24-receive.lgo).

The ACK queue profile uses the pipe-0 setup and hardware ACK. The full
CrispBASIC and CrispLogo builds also support selective NO_ACK when
enabled with `Nrf24NetworkAck`. The examples fill all three entries,
report −7 on a fourth enqueue, then retry after −4 and print 1 when the
batch drains. The receiver reports 14, 15, and 16 in order.

```sh
node tools/test-uno-kit-nrf24-paired.mjs /path/to/bw-board sender.hex receiver.hex native-queue
```


## Use network and queue calls in one ACK program

Build both ends with `nrf24-full`. This ACK profile includes the
portable radio provider and flat API, with the Uno console and Timer 1
for delays. It omits the unused I²C provider to free flash. The smaller
ACK profiles still work for programs that only need one set of calls.

| Role | Program | What it does |
| --- | --- | --- |
| Initiator | [ACK C](../atmega328p/uno-kit-nrf24-duplex-send.c) | Queues an acknowledged packet and a NO_ACK packet for pipe 2, reads three ACK bytes, sends to pipe 1, then listens for the reply. |
| Responder | [ACK Pascal](../atmega328p/uno-kit-nrf24-duplex-receive.p) | Listens on pipes 1 and 2, provides ACK data on pipe 2, then switches to TX and queues two reply packets. |

Use the same D9–D13 wiring on each Uno R3 or classic Nano. Start the
responder before the initiator. With the ACK toolchain configured as
shown in the [native Uno guide](../../../docs/uno-kit-native.md), run
these commands from the CrispLib checkout.

```sh
tools/build-uno-kit-ack.sh examples/circuit/atmega328p/uno-kit-nrf24-duplex-send.c out/rf24-c nrf24-full
tools/build-uno-kit-pascal.sh examples/circuit/atmega328p/uno-kit-nrf24-duplex-receive.p out/rf24-pascal nrf24-full
node tools/test-uno-kit-nrf24-paired.mjs /path/to/bw-board \
  out/rf24-c/uno-kit-nrf24-duplex-send.hex out/rf24-pascal/uno-kit-nrf24-duplex-receive.hex native-duplex
```

The C board prints `42 43 44`, then `2 21` and `2 22`. The
Pascal board prints `2 14`, `2 15`, `1 16`, and the queue-drained
status `1`. The replay also checks pipe masks and FIFO order.
