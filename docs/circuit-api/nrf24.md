# nRF24L01+ 2.4 GHz radio

Select the SPI pins and CE pin once, then tune channels, listen for packets, and send or receive payload bytes.

## How it works

The transceiver sends and receives addressed packets over a 2.4 GHz radio link. Select SPI pins and initialize CE, channel, and payload width once, then switch between transmitting and listening.

## How to use it

Connect SCK, MOSI, CSN, MISO, and CE, plus 3.3 V power and ground. Both radios must share the same RF channel and pipe address to exchange packets.

Wire SCK, MOSI, CSN, MISO, and CE, initialize both radios on the same channel with payload width 1, call NrfListen(1) on the receiver, and transmit a byte with NrfSend or NrfSendNoAck. Poll NrfAvailable before reading with NrfRead. The quick start sends the byte 65 without requesting acknowledgment and prints 0 when transmission completes. To see data arrive, open CrispLib nRF24 packet exchange in Circuit or Code. The example uses two simulated radios and prints the received bytes 65 and 67. The hosted calls carry one application byte. Native C callers can send full packets with their own byte arrays.

[Set up the Circuit library](README.md) · [Platform coverage](../circuit-platforms.md)

## Quick start

Choose your language. A negative return is an error. Read functions return the reading directly.

<details>
<summary>ACK EM BASIC</summary>

```basic
10 CLK%=13: MOSI%=11: CS%=10: MISO%=12
20 CALL clbnrfselect(CLK%, MOSI%, CS%, MISO%, RESULT%)
30 IF RESULT% < 0 THEN 9000
40 CE%=9: RFCHANNEL%=76: PAYLOADSIZE%=1
50 CALL clbnrfbegin(CE%, RFCHANNEL%, PAYLOADSIZE%, RESULT%)
60 IF RESULT% < 0 THEN 9000
70 OCTET%=65
80 CALL clbnrfsendnoack(OCTET%, RESULT%)
90 IF RESULT% < 0 THEN 9000
100 PRINT RESULT%
110 END
9000 PRINT RESULT%
9010 END
```

</details>

<details>
<summary>CrispBASIC</summary>

```basic
REM USE CRISPLIB nrf24
clk% = 13
mosi% = 11
cs% = 10
miso% = 12
result% = FNCircuitNrfSelect(clk%, mosi%, cs%, miso%)
IF result% < 0 THEN ERROR 100, "Circuit call failed"
ce% = 9
rfchannel% = 76
payloadsize% = 1
result% = FNCircuitNrfBegin(ce%, rfchannel%, payloadsize%)
IF result% < 0 THEN ERROR 100, "Circuit call failed"
octet% = 65
result% = FNCircuitNrfSendNoAck(octet%)
IF result% < 0 THEN ERROR 100, "Circuit call failed"
PRINT result%
END
```

</details>

<details>
<summary>CrispLogo</summary>

```logo
to demo
  ; clk = 13, mosi = 11, cs = 10, miso = 12
  make "result (clnrfselect 13 11 10 12)
  if :result < 0 [print :result stop]
  ; ce = 9, rf channel = 76, payload size = 1
  make "result (clnrfbegin 9 76 1)
  if :result < 0 [print :result stop]
  ; octet = 65
  make "result (clnrfsendnoack 65)
  if :result < 0 [print :result stop]
  print :result
end
demo
```

</details>

<details>
<summary>Cowgol</summary>

```cowgol
include "cowgol.coh";
include "circuit.coh";
include "peripherals.coh";
var result: int16;
# clk = 13, mosi = 11, cs = 10, miso = 12
result := ClNrfSelect(13, 11, 10, 12);
if result < 0 then ExitWithError(); end if;
# ce = 9, rf channel = 76, payload size = 1
result := ClNrfBegin(9, 76, 1);
if result < 0 then ExitWithError(); end if;
# octet = 65
result := ClNrfSendNoAck(65);
if result < 0 then ExitWithError(); end if;
print_i16(result as uint16); print_nl();
```

</details>

<details>
<summary>ACK Pascal</summary>

```pascal
program demo(output);
var result: integer;
function ClNrfSelect(clk, mosi, cs, miso: integer): integer; extern;
function ClNrfBegin(ce, rfchannel, payloadsize: integer): integer; extern;
function ClNrfSendNoAck(octet: integer): integer; extern;
begin
  { clk = 13, mosi = 11, cs = 10, miso = 12 }
  result := ClNrfSelect(13, 11, 10, 12);
  if result < 0 then halt;
  { ce = 9, rf channel = 76, payload size = 1 }
  result := ClNrfBegin(9, 76, 1);
  if result < 0 then halt;
  { octet = 65 }
  result := ClNrfSendNoAck(65);
  if result < 0 then halt;
  writeln(result:1)
end.
```

</details>

## Functions

### NrfSelect(clk, mosi, cs, miso)

Select the four SPI pins (SCK, MOSI, CSN, MISO). Returns 0.

- `clk` — SPI clock pin.
- `mosi` — SPI data-out pin.
- `cs` — Chip-select or LOAD pin.
- `miso` — SPI data-in pin.

<details>
<summary>See calls in each language</summary>

| Language | Example call | Result |
| --- | --- | --- |
| ACK EM BASIC | `CALL clbnrfselect(CLK%, MOSI%, CS%, MISO%, RESULT%)` | `RESULT%` |
| CrispBASIC | `result% = FNCircuitNrfSelect(clk%, mosi%, cs%, miso%)` | `result%` |
| CrispLogo | `make "result (clnrfselect :clk :mosi :cs :miso)` | `:result` |
| Cowgol | `result := ClNrfSelect(clk, mosi, cs, miso);` | `result: int16` |
| ACK Pascal | `result := ClNrfSelect(clk, mosi, cs, miso);` | `result: integer` |

</details>

### NrfBegin(ce, rf_channel, payload_size)

Configure the CE pin, tune the RF channel (0–125), set the static payload width (one or two bytes) and power up the radio. Returns 0.

- `ce` — nRF24L01+ chip-enable pin.
- `rf_channel` — 2.4 GHz RF channel offset, 0–125 (2400 + channel MHz).
- `payload_size` — Static payload width in bytes, 1–2. The second transmit byte is zero padding.

<details>
<summary>See calls in each language</summary>

| Language | Example call | Result |
| --- | --- | --- |
| ACK EM BASIC | `CALL clbnrfbegin(CE%, RFCHANNEL%, PAYLOADSIZE%, RESULT%)` | `RESULT%` |
| CrispBASIC | `result% = FNCircuitNrfBegin(ce%, rfchannel%, payloadsize%)` | `result%` |
| CrispLogo | `make "result (clnrfbegin :ce :rf_channel :payload_size)` | `:result` |
| Cowgol | `result := ClNrfBegin(ce, rf_channel, payload_size);` | `result: int16` |
| ACK Pascal | `result := ClNrfBegin(ce, rf_channel, payload_size);` | `result: integer` |

</details>

### NrfSetChannel(rf_channel)

Tune the transceiver to RF channel 0–125 (2400 + channel MHz). Returns 0.

- `rf_channel` — 2.4 GHz RF channel offset, 0–125 (2400 + channel MHz).

<details>
<summary>See calls in each language</summary>

| Language | Example call | Result |
| --- | --- | --- |
| ACK EM BASIC | `CALL clbnrfsetchannel(RFCHANNEL%, RESULT%)` | `RESULT%` |
| CrispBASIC | `result% = FNCircuitNrfSetChannel(rfchannel%)` | `result%` |
| CrispLogo | `make "result (clnrfsetchannel :rf_channel)` | `:result` |
| Cowgol | `result := ClNrfSetChannel(rf_channel);` | `result: int16` |
| ACK Pascal | `result := ClNrfSetChannel(rf_channel);` | `result: integer` |

</details>

### NrfListen(enabled)

Start (1) or stop (0) listening in PRIM_RX mode. Returns 0.

- `enabled` — 0 to disable or 1 to enable.

<details>
<summary>See calls in each language</summary>

| Language | Example call | Result |
| --- | --- | --- |
| ACK EM BASIC | `CALL clbnrflisten(ENABLED%, RESULT%)` | `RESULT%` |
| CrispBASIC | `result% = FNCircuitNrfListen(enabled%)` | `result%` |
| CrispLogo | `make "result (clnrflisten :enabled)` | `:result` |
| Cowgol | `result := ClNrfListen(enabled);` | `result: int16` |
| ACK Pascal | `result := ClNrfListen(enabled);` | `result: integer` |

</details>

### NrfSend(octet)

Transmit one payload byte with auto-acknowledgment. Returns 0 on ACK, or a negative status on MAX_RT or error.

- `octet` — Eight-bit value from 0 to 255.

<details>
<summary>See calls in each language</summary>

| Language | Example call | Result |
| --- | --- | --- |
| ACK EM BASIC | `CALL clbnrfsend(OCTET%, RESULT%)` | `RESULT%` |
| CrispBASIC | `result% = FNCircuitNrfSend(octet%)` | `result%` |
| CrispLogo | `make "result (clnrfsend :octet)` | `:result` |
| Cowgol | `result := ClNrfSend(octet);` | `result: int16` |
| ACK Pascal | `result := ClNrfSend(octet);` | `result: integer` |

</details>

### NrfSendNoAck(octet)

Transmit one payload byte without requesting an acknowledgment (W_TX_PAYLOAD_NOACK). Returns 0.

- `octet` — Eight-bit value from 0 to 255.

<details>
<summary>See calls in each language</summary>

| Language | Example call | Result |
| --- | --- | --- |
| ACK EM BASIC | `CALL clbnrfsendnoack(OCTET%, RESULT%)` | `RESULT%` |
| CrispBASIC | `result% = FNCircuitNrfSendNoAck(octet%)` | `result%` |
| CrispLogo | `make "result (clnrfsendnoack :octet)` | `:result` |
| Cowgol | `result := ClNrfSendNoAck(octet);` | `result: int16` |
| ACK Pascal | `result := ClNrfSendNoAck(octet);` | `result: integer` |

</details>

### NrfAvailable()

Return 1 when a received packet is waiting in the RX FIFO, 0 when empty, or a negative status on error.

<details>
<summary>See calls in each language</summary>

| Language | Example call | Result |
| --- | --- | --- |
| ACK EM BASIC | `CALL clbnrfavailable(RESULT%)` | `RESULT%` |
| CrispBASIC | `result% = FNCircuitNrfAvailable` | `result%` |
| CrispLogo | `make "result (clnrfavailable)` | `:result` |
| Cowgol | `result := ClNrfAvailable();` | `result: int16` |
| ACK Pascal | `result := ClNrfAvailable;` | `result: integer` |

</details>

### NrfRead()

Read and dequeue one payload byte (0–255) from the RX FIFO, or a negative status if empty or on error.

<details>
<summary>See calls in each language</summary>

| Language | Example call | Result |
| --- | --- | --- |
| ACK EM BASIC | `CALL clbnrfread(RESULT%)` | `RESULT%` |
| CrispBASIC | `result% = FNCircuitNrfRead` | `result%` |
| CrispLogo | `make "result (clnrfread)` | `:result` |
| Cowgol | `result := ClNrfRead();` | `result: int16` |
| ACK Pascal | `result := ClNrfRead;` | `result: integer` |

</details>

### NrfCarrierDetect()

Return 1 if the Received Power Detector (RPD) latched a carrier on the active channel, 0 otherwise, or a negative status on error.

<details>
<summary>See calls in each language</summary>

| Language | Example call | Result |
| --- | --- | --- |
| ACK EM BASIC | `CALL clbnrfcarrierdetect(RESULT%)` | `RESULT%` |
| CrispBASIC | `result% = FNCircuitNrfCarrierDetect` | `result%` |
| CrispLogo | `make "result (clnrfcarrierdetect)` | `:result` |
| Cowgol | `result := ClNrfCarrierDetect();` | `result: int16` |
| ACK Pascal | `result := ClNrfCarrierDetect;` | `result: integer` |

</details>

## Tested boards and languages

| Execution route | Board profiles | Languages | Scope and evidence |
| --- | --- | --- | --- |
| Hosted Circuit | Arduino Uno R3, Arduino Nano (classic), Arduino Mega, Raspberry Pi Pico (RP2040), ESP8266, micro:bit breakout, STM32F030F4, STC89C52RC | All five | Two wired radios, acknowledgment and no-acknowledgment sends, retry exhaustion after a channel change, and receive FIFO readback. [Replay and setup](../circuit-platforms.md#hosted-radio-packets) |

All five means ACK EM BASIC, CrispBASIC, CrispLogo, Cowgol, and ACK Pascal. Other board and language combinations await a provider, toolchain, or wired replay.

Physical board measurements are pending.

## Native C packet buffers

Use [nrf24.h](../../include/crisp/nrf24.h) with a radio handle whose SPI,
CE, and delay callbacks are configured for your board. The byte-oriented
Circuit calls above use the hosted provider. For native C, pass an array to
`crisp_nrf24_send(radio, payload, length)` or `crisp_nrf24_send_no_ack`.
Send 1 to 32 bytes. Static sends pad shorter messages with zeros to the
configured width. A longer message returns −1 before sending or changing
the radio. For dynamic payloads, enable variable widths on both radios.
[Nordic nRF24L01+ Product Specification, section 7.3.4](https://devzone.nordicsemi.com/cfs-file/__key/communityserver-discussions-components-files/4/nRF24L01P_5F00_PS_5F00_v1.0.pdf#page=29)

`crisp_nrf24_read(radio, buffer, capacity)` returns the number of bytes
copied, 0 when there is no packet, or a negative status on error. An empty
FIFO leaves the buffer intact. A short buffer consumes the whole packet
and keeps only the bytes that fit, so use a 32-byte buffer when you need
the full payload.

```c
unsigned char message[CRISP_NRF24_MAX_PAYLOAD];
int received = crisp_nrf24_read(&radio, message, sizeof(message));

if (received > 0) {
    handle_message(message, received);
} else if (received < 0) {
    report_radio_error(received);
}
```

The strict C89 provider fixture exercises static and dynamic transfers
through a two-radio mock. The board table above identifies the wired
Circuit replays.
[Native C packet fixture](../../tests/nrf24-c/check.c) · [Board provider ABI](../circuit-peripherals.md#how-the-operation-ids-work)
