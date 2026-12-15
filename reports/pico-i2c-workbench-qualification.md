# Pico composite I²C and SPI qualification

The **Pico** choice in Brickwright's Circuit Editor loads a wired
schematic and RP2040 UF2 on all three shared cards. Pico 2 uses ARM ELF.
The snapshot lesson uses named device functions on both boards. Its
SGP30 has a separate 1.8 V supply and level shifter.

| Circuit card | Firmware verified | Wired runs | What passed |
| --- | --- | ---: | --- |
| 5 V I²C peripherals | Pico in all five languages | 30 | Two cold boots, SCL and SDA held, and recovery after releasing either line. Each cold boot decoded 113 frames and checked the LED, LCD, clock and EEPROMs. The DAC measured 3.747 V. |
| SPI and I²C peripherals | Pico in all five languages | 15 | Two cold boots and disconnected MISO. Checked 24 matrix frames, seven ADC frames, the BH1750 integration wait, AS5600 data, and SSD1306 page bytes. |
| I²C sensor snapshots | Pico and Pico 2 in all five languages | 60 | Two cold boots, wrong ID, conversion pending, and independent corruption of each SGP30 CRC. Checked complete sample bytes, bus release, 3.3 V and 1.8 V levels, and the reported fault statuses. The maximum measured VEML7700 clock periods were 18.92 µs on Pico and 15.24 µs on Pico 2. |

Chromium selected the expected circuit and firmware for all 30 chip and
language choices. Three edited Pico CrispBASIC projects and one edited
Pico 2 snapshot project rebuilt from their exported ZIPs, validated on
import, and replayed on the same schematics. The focused Brickwright
regression suites passed 28 tests.

The simulator runs used bw-board `af38f0f266724f9b13e557e9f12afa7bafdeb387`
and bw-circuit-ui `ac8a1d98774287d2abf284420059e7f02f4a38cf`.
The measurements are simulator results.

The C toolchain and Pico 2 startup used Pico SDK 2.2.0 and GNU Arm GCC
13.2.1. The language tool revisions were CrispBASIC `2a64e7143e82729424cb97d3eec28dbebc976e0e`, CrispLogo
`a99d45209d19061ae7804a2566294b3a3226340c`, and Cowgol
`cd3a20cebc4872c85c71d78d320f0c012e2d08e0`. The staged `bin/ack`
SHA-256 was
`34c87fc81bc8b1a94e28422a3127cfd7641a3118f80d7ec791e6f79d75c39ae0`.

[5 V I²C](../docs/pico-i2c.md) · [SPI and I²C](../docs/pico-spi-sensors.md) ·
[Sensor snapshots](../docs/i2c-sensor-snapshots.md#use-the-examples)

| Board | Lesson | Consumer | Image SHA-256 |
| --- | --- | --- | --- |
| pico | 5 V I²C peripherals | ACK EM BASIC | `dc409d02850438be742c32ad4378b47eadb2f3d6edc99b9ce53155d7719ecd52` |
| pico | 5 V I²C peripherals | CrispBASIC | `7cb8fd26c91888163903d8c89162c7da66f518e7f577f19f6c1c9fc821cbd794` |
| pico | 5 V I²C peripherals | CrispLogo | `c81b40ff3581a974e26ce46c3b5483f0add8b4daa5fae89e77b211fa0aae562f` |
| pico | 5 V I²C peripherals | Cowgol | `07bb8241ce40d3e835356063826f209a6c6ca8b9c7a93b196eeb46790524bc41` |
| pico | 5 V I²C peripherals | ACK Pascal | `ef07cca31a4a58efc411a1fc14f7f8d431acca7e69f68828bfe60303706b74c4` |
| pico | SPI and I²C peripherals | ACK EM BASIC | `a64da0bb194bbc49e4f1b81683b552df7b5aa008246b124408207427c2208a73` |
| pico | SPI and I²C peripherals | CrispBASIC | `c95e4fcc5e385d554ea00318453b0db5618113167bc6943fea2a2fa33d786c63` |
| pico | SPI and I²C peripherals | CrispLogo | `deb1df8d0840eb95daaf993d6f3a38e8e631e631b409be75e6fb772a4cf9ca44` |
| pico | SPI and I²C peripherals | Cowgol | `4fac5cf54abe902ec2f927b7d30569e2b72d2a5fbed41c813b7c6a8155d82570` |
| pico | SPI and I²C peripherals | ACK Pascal | `2f651cf8eecca3e8070dd6720537e0198156986ab08966e64ff4156ad5836f83` |
| pico | I²C sensor snapshots | ACK EM BASIC | `f5678d882cc7dbcdfe5a0c5800410a91de48eed2608be25808a92704cfb49054` |
| pico | I²C sensor snapshots | CrispBASIC | `2eda0d5267f5d8599c827ae0bbc731336eeda8bfea2ea06c02e37cf7dee89048` |
| pico | I²C sensor snapshots | CrispLogo | `c5154ad3e4dab5de57ff60dcf9754369fab2f9d39c054881ab4294cceca4a3dd` |
| pico | I²C sensor snapshots | Cowgol | `02682eb5fc98d9b8985591852bfc361559c04b32ae5def780fd2a57a1b4e7c0e` |
| pico | I²C sensor snapshots | ACK Pascal | `fc6007533b99444cf3882053cea0346785b6b17f9d1cce1cf10e8444c54ee15f` |
| pico2 | I²C sensor snapshots | ACK EM BASIC | `9fedebc42a0d1104e2d2d1f95f966870e839f4fedd36782c96ebe593980b04f7` |
| pico2 | I²C sensor snapshots | CrispBASIC | `30f9e1b46b467c26ae573c04e30f26b5ce046d1c92558a89e6140b02ed833464` |
| pico2 | I²C sensor snapshots | CrispLogo | `fd5e1cf7d6e357ffe4bbdffbd85a54f495081dfd99d05e893745155b22f6bf78` |
| pico2 | I²C sensor snapshots | Cowgol | `44be03489e988a48d87070fb82b9b1b1e77e11c76ba7f14fc5163c14fbfa2fbc` |
| pico2 | I²C sensor snapshots | ACK Pascal | `4cb752efe0f3f26aa72b1c3ebb1afb0d20c88c1ca2403ca60df965559b7402e2` |
