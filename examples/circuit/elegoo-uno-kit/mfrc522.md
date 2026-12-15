# Read a kit tag with the MFRC522

Open **File → Examples → CrispLib → KitRfid** in Arduino IDE. Upload to an
Uno R3 and open Serial Monitor at 115200 baud. Present one kit tag. The sketch
prints its UID bytes in hexadecimal and the final select acknowledgment (SAK).
Remove the tag from the field before presenting it again.

## Wire an Uno R3

| MFRC522 breakout | Uno R3 |
| --- | --- |
| 3.3 V | 3.3 V supply |
| GND | Ground shared with the Uno |
| SDA / SS | D10, through 5 V to 3.3 V logic translation |
| SCK | D13, through 5 V to 3.3 V logic translation |
| MOSI | D11, through 5 V to 3.3 V logic translation |
| MISO | D12, reader-to-Uno signal |
| RST | D9, through 5 V to 3.3 V logic translation |
| IRQ | Leave disconnected |

On the kit board **SDA / SS** is the SPI select. Use a 3.3 V breakout supply
and a shifter or buffer rated for SPI on the Uno-to-reader lines. Keep the
reader close to its tag. [MFRC522 electrical characteristics and SPI timing](https://www.nxp.com/docs/en/data-sheet/MFRC522.pdf)

## Read and interpret

```cpp
Crisp::MFRC522 reader(10, 9);
crisp_mfrc522_tag tag;
int setupResult = reader.begin();
int status = reader.poll(tag);
```

Call `poll` only after `begin` returns `CRISP_MFRC522_OK`. A result of
`CRISP_MFRC522_TAG` fills `uid`, `uid_length`, `atqa` and `sak`. The portable
C driver uses `crisp_mfrc522_init` and `crisp_mfrc522_poll` with the same tag
and status types. Pass a mode 0, MSB-first SPI transport and a microsecond
sleep callback. Deassert hardware reset before initialization.

| Status | Meaning |
| --- | --- |
| `1` | Tag found. The UID has 4, 7 or 10 bytes. |
| `0` | No new tag replied. |
| `-1` | Missing argument, callback or reader initialization. |
| `-2` | SPI transport callback failed. |
| `-3` | Reader revision unrecognized. Check power, reset and SPI wiring. |
| `-4` | Reader failed to complete an operation, or the tag left during selection. |
| `-5` | Wrong frame length, framing bits, checksum or CRC. |
| `-6` | Tag replies collided. Present one tag. |
| `-7` | Reader reported a hardware fault. |

This driver selects classroom Type A tags and reads their UIDs. It recognizes
all three standard UID lengths and checks cascade checksums and the SELECT
reply CRC. Use `crisp_mfrc522_type_hint` for a broad family hint. A UID and a
type hint are data for identification exercises. They do not authenticate a
tag. [NXP UID cascade guide](https://www.nxp.com/docs/en/application-note/AN10927.pdf)

The host test replays SPI transactions for the three UID lengths, a quiet field,
a collision, a lost tag, timing failure and bad replies. Hardware verification
requires an actual kit reader and tag.

## Run the simulated Uno bench

Open the [Circuit Designer bench](mfrc522-uno.json) with the MFRC522 model
installed and load either native Uno example. The bench starts with one
synthetic tag present. Turn **Tag present** off and on to present it again.
The simulated signal wires represent the level-translated connections in
the physical wiring table.

The native Uno CrispBASIC and ACK Pascal examples use the same wiring. The
optional AVR replay models RC522 replies over SPI and checks the firmware's
actual UART output. Pass an installed AVR8js module path and a native Uno HEX
image to `node tests/replay-uno-kit-rfid.mjs AVR8JS_PATH IMAGE.hex basic` or
use `pascal` as the last argument for the ACK Pascal image.
