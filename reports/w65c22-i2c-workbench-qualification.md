# 65C02 composite I²C and SPI qualification

Brickwright's **6502 Breadboard** choice serves three shared CrispLib cards
in all five languages. The two combined I²C cards use new schematics and
ROMs. The mixed SPI/I²C card retains its reference images and now sets the
ACK machine preset for ACK EM BASIC and ACK Pascal.

The wired replays ran the exact gallery schematics against bw-board
`af38f0f266724f9b13e557e9f12afa7bafdeb387` and bw-circuit-ui
`ac8a1d98774287d2abf284420059e7f02f4a38cf`. The two new ROM sets were
built with ACK `0a66ea4437bde29ce287fb19e621379ff92ed624`, CrispBASIC
`2a64e7143e82729424cb97d3eec28dbebc976e0e`, CrispLogo
`a99d45209d19061ae7804a2566294b3a3226340c`, Cowgol
`cd3a20cebc4872c85c71d78d320f0c012e2d08e0`, and LLVM-MOS Clang
`a40207a371b60ff787ece46817d9c0f62eada719`. Each ROM occupies a 32 KiB
image file.

| Circuit card | Wired runs | What passed |
| --- | ---: | --- |
| I²C peripherals | 30 | Two cold boots, missing pull-ups, held SCL, held SDA, and a 300 µs clock stretch per language. The two normal runs each decoded 113 frames, checked the LED and two LCD rows, set the RTC, measured 3.747 V on the DAC, and checked writable and protected EEPROM contents. |
| I²C sensor snapshots | 30 | Two cold boots, wrong chip ID, conversion pending, and independent corruption of each SGP30 CRC per language. The normal runs checked the full sample bytes, address NACK, integration times, idle lines, 3.3 V sensor branch and 1.8 V gas branch. The longest VEML7700 clock period was 91 µs. |
| SPI and I²C peripherals | 15 | Two cold boots and a disconnected MISO per language. Rechecked the LED matrix, ADC, OLED framebuffer, light and magnetic angle transfers, and idle SPI selects during I²C activity. |

Opened all 15 **Chip → Language** choices in Chromium with the pinned
Examples Browser and checked the selected schematic, ROM, and machine
preset. Each of the three edited CrispBASIC ZIPs rebuilt from its
extracted contents, passed firmware-result import, and ran on its
reference circuit. The focused Brickwright suites passed 28
tests. Measurements are from simulation.

[Wiring, language sources, and replay commands](../docs/w65c22-i2c-workbenches.md)

| Lesson | Consumer | Preset | ROM SHA-256 |
| --- | --- | --- | --- |
| i2c-peripherals | ACK EM BASIC | ACK/G-Pascal | `1770b62ed51cc2fb89dda1ecceee7f841a227e2fa882a4bc19de21b10cfbbeaf` |
| i2c-peripherals | CrispBASIC | Eater | `93d6ca61a6bea588b8148ff49612548479b103375daa940ce6150ea949bd1856` |
| i2c-peripherals | CrispLogo | Eater | `4d709c5c278606a29c188da3e29e5cfe7d896093d79edb9c3d9a42a109132062` |
| i2c-peripherals | Cowgol | Eater | `0805b999467a5aeafe37b04db396109e069787daf48d2d470e02a1efbddce3cd` |
| i2c-peripherals | ACK Pascal | ACK/G-Pascal | `ae4c1752b1e2e7f731871108e0e8bd9f0314f54a46c12a015656adc33849875d` |
| sensor-snapshots | ACK EM BASIC | ACK/G-Pascal | `4588e0e394c474b81c31e5b6f4d2701a1db46f53b5a5943b7b56abcaacd23ae3` |
| sensor-snapshots | CrispBASIC | Eater | `aa085058ebedc8b27c271dd3a69f105c00fc7c9555944ee1d084c972c7ab6581` |
| sensor-snapshots | CrispLogo | Eater | `332cf5c1b37901855b73b13b4d0b0ac71e7cea161d4c2dd6bd49ad688c949756` |
| sensor-snapshots | Cowgol | Eater | `dbd69c69226e6c7de27ce28704af91d4b883f03c6426bc2e1f05d79be5d51466` |
| sensor-snapshots | ACK Pascal | ACK/G-Pascal | `0d8b2bf9d93b22733ff8a6856b064ac5c74358323612681313e305d45e92a62d` |
| spi-sensors | ACK EM BASIC | ACK/G-Pascal | `b09312e23f41e37dccbda5eaaa804812a1bc118fe9ce5d6ace0b8a91d7a00e26` |
| spi-sensors | CrispBASIC | Eater | `75374d3911a5da9c335dcd3ead9587bc03a00e094ee491ab584b40177b7df333` |
| spi-sensors | CrispLogo | Eater | `797d91af1aadd2e746ab465542443e26e66ab47d1c0a361b4aac503be83ae706` |
| spi-sensors | Cowgol | Eater | `8d4224d8d22349ace5409f310126bbd1904787f8b1dac875dfb2ec81216b0f43` |
| spi-sensors | ACK Pascal | ACK/G-Pascal | `5713efa86f7171c620d7105d07756881ed35b49dce309e8ebd53f6d084fe1e30` |
