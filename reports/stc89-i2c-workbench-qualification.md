# STC89C52RC combined I²C and SPI qualification

Each shared Circuit Editor card has an STC89C52RC schematic and an
Intel HEX image in ACK EM BASIC, CrispBASIC, CrispLogo, Cowgol, and
ACK Pascal. See the [workbench guide](../docs/stc89-i2c-workbenches.md)
for pin assignments, source, device APIs, and CLI replay commands.

| Circuit card | Wired runs | What passed |
| --- | ---: | --- |
| 5 V I²C peripherals | 30 | Two cold boots, SCL and SDA held, and recovery after releasing either line. Checked the expander LED, LCD text, RTC transfer, DAC voltage, EEPROM write cycle, and write protection. |
| I²C sensor snapshots | 40 | Two cold boots, wrong color and motion IDs, color conversion pending, corruption of each SGP30 CRC, and sensor address NACK. Checked the five snapshots and bus timing on the level-shifted fixture. |
| SPI and I²C peripherals | 30 | Two cold boots, disconnected MISO, OLED NACK, SCL held, and SDA held. Checked all 16 matrix frames, ADC half-scale and conversion timing, BH1750 integration, AS5600 data, and the final OLED byte. |

The five-language Chromium picker check passed for each of the three
cards. Three edited CrispBASIC projects rebuilt from exported ZIPs,
validated on import, and ran on the same wired fixtures. The focused
Brickwright regression suites passed 28 tests. The catalogue check
also confirms all ten board choices in all five languages on each card.

Cowgol's 5 V lesson writes both EEPROMs and the DAC. The simulator
checks the two EEPROM contents and the DAC output directly so the
firmware fits in flash. This image uses 159 bytes of on-chip XRAM.
The ACK BASIC images use a polled UART status reporter. The mixed
ACK Pascal image uses the application stack in on-chip XRAM with
the same 8 KiB flash limit. The UART, timing, and voltage measurements
here are simulator results.

The simulator runs used bw-board `af38f0f266724f9b13e557e9f12afa7bafdeb387`
and bw-circuit-ui `ac8a1d98774287d2abf284420059e7f02f4a38cf`.
The toolchain versions were SDCC 4.2.0, CrispBASIC
`2a64e7143e82729424cb97d3eec28dbebc976e0e`, CrispLogo
`a99d45209d19061ae7804a2566294b3a3226340c`, and Cowgol
`cd3a20cebc4872c85c71d78d320f0c012e2d08e0`. The staged `bin/ack`
SHA-256 was
`34c87fc81bc8b1a94e28422a3127cfd7641a3118f80d7ec791e6f79d75c39ae0`.

Flash footprint is measured from address zero through the highest
occupied address. The limit is 8,192 bytes.

| Circuit card | Consumer | Flash footprint in bytes | Intel HEX SHA-256 |
| --- | --- | ---: | --- |
| 5 V I²C peripherals | ACK EM BASIC | 8,132 | `dc6dfc4562ffab957bab54d3dbbee6e83dfdbf16c2f67680613ba4d8214bd9c3` |
| 5 V I²C peripherals | CrispBASIC | 7,916 | `072e77783c109416a48a2c26bdedc6e9772761c895e6eb56725c506308b0f358` |
| 5 V I²C peripherals | CrispLogo | 7,458 | `94fb53804d4c974ac979ef1c94dd3bc703fe06a17cd6c57ff60bf1a31f65c0dc` |
| 5 V I²C peripherals | Cowgol | 8,147 | `c9dff5febcba7e10d93c89fd2cafae6ca77a927875e009b49eff083e954290a9` |
| 5 V I²C peripherals | ACK Pascal | 6,878 | `219764dbf7f3a83e541e936b3cc4c781e6d5f7bf46bd782f6f2275f108b8b039` |
| I²C sensor snapshots | ACK EM BASIC | 7,287 | `2bcd038b92ce8696897ac522761d76436832fd92a908cf84583801786bcf2fb6` |
| I²C sensor snapshots | CrispBASIC | 7,882 | `0731f8bee1e74d170469a5e06dc04ddcbc842fc1452074afb7258cd6c49aa01b` |
| I²C sensor snapshots | CrispLogo | 6,315 | `7ff587cc59594eaf75d9438e0cc6a020b97b147072a42a2115e2061b889bd109` |
| I²C sensor snapshots | Cowgol | 7,744 | `98619e9f354b45316e3613c3c8e6ab28b1937dc497c96421fe28d1624e8d0029` |
| I²C sensor snapshots | ACK Pascal | 7,084 | `471366b1c919c966f7595ea13fab41f094e201a99b5b80337675f2b950cde369` |
| SPI and I²C peripherals | ACK EM BASIC | 7,024 | `28fad39f69bc7c7f0a547b75dd8ae891eef936a6079f37bc6b8796e8beacf779` |
| SPI and I²C peripherals | CrispBASIC | 5,936 | `5bc96ef1719f42530c151bd286e190272b09bfe809bcd92653e23eb8c8f38efe` |
| SPI and I²C peripherals | CrispLogo | 5,881 | `7841c3c7cda3184815a343d7549f9954361375d78deaeaa878f3c65bc770e1f9` |
| SPI and I²C peripherals | Cowgol | 7,011 | `997083265d365812056d339e8c786e30c2d7e4ae4a4f0fe92351504d079ccaed` |
| SPI and I²C peripherals | ACK Pascal | 5,749 | `8cb93bba3deee0ef6a994da21355396fcba6411ca6cf72682af8351a6416a81e` |
