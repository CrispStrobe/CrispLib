# BMP280 qualification on 65C02 and Z80/CP/M

The two wired Circuit fixtures read a model set to −12.5 °C and 98,760 Pa.
All native builds use the fixed-width compensation path with signed 32-bit
intermediates. The VIA fixture translates the 5 V controller bus to 3.3 V.
The Z80 fixture uses the open-drain latch outputs and a 74HCT244 readback
buffer on the 3.3 V sensor bus. See [wiring and replay commands](../docs/retro-bmp280.md).

## Toolchain and simulator identity

| Tool | Tested revision or executable SHA-256 |
| --- | --- |
| ACK CP/M | `c55f2ebc94d3f97e8fdbcb44947fb0a6b602ad3c7af7f641628e4ccf35a3ff36` |
| ACK eater65c02 | `41041488f2280831f81fe7b662deb83cb4daf24c` |
| CrispBASIC SDK | `2a64e7143e82729424cb97d3eec28dbebc976e0e` |
| CrispLogo native compiler | `d44f10de46ac966adbca6803c90608f250d646cd912e45a8011a96d68f46c73a` |
| Cowgol 65C02 compiler checkout | `cd3a20cebc4872c85c71d78d320f0c012e2d08e0` |
| Cowgol Z80 EM22 front end | `4494e37b44d80bdd9acdf987ae1fa57cbc7bf3d5a2a664b01d143f2c9821b3ae` |
| LLVM-MOS Eater Clang | `a40207a371b60ff787ece46817d9c0f62eada719` |
| bw-board wired simulator | `af38f0f266724f9b13e557e9f12afa7bafdeb387` |
| bw-circuit-ui circuit model | `ac8a1d98774287d2abf284420059e7f02f4a38cf` |

## Native images

The wait is the interval from the configuration write to the first trim read
on the first cold boot. All ten programs read address 0x77 and rejected
address 0x76 before confirming both cached fields were invalidated.

| Simulator profile | Language | Image bytes | Wait (ms) | Image SHA-256 |
| --- | --- | ---: | ---: | --- |
| gpascal | ACK EM BASIC | 32768 | 26.330 | `5b676099e9318ede2cf4f7c450390c8feef3cddc0661e7b296dba97c3ca96e0a` |
| eater | CrispBASIC | 32768 | 11.235 | `819a8099f0c6e3aeff6def054e3db8934d3a8661c1f8b64d41fecbaac2a55135` |
| eater | CrispLogo | 32768 | 19.986 | `6c167767202183be23968a3a915ad37c12b1561f6b7c542db301823ac47c9309` |
| eater | Cowgol | 32768 | 11.439 | `062915786394260afc9c1710a38719eafdea13eb95a44edd10a9f817478bd1f2` |
| gpascal | ACK Pascal | 32768 | 24.802 | `5eb805bc135c79184d317787a20d6a2196f359b20a510487676ec411fdf5ec32` |
| z80 | ACK EM BASIC | 17175 | 11.273 | `881b47de1a26876a5672574e03a3154cde9dd5525f6d92e149836fb7af991c76` |
| z80 | CrispBASIC | 13003 | 11.384 | `934c71fbcbeaf7ac016a0db650401cd025e24229d47fe3ee10ac34fa4fa7e96b` |
| z80 | CrispLogo | 22699 | 24.208 | `7d0d9c0698580cf6b0d0afa4bd18148201eaf246325c7ebea53a23d98838773b` |
| z80 | Cowgol | 9059 | 11.245 | `8db0eebd60715d89cae88c19a6767e175603f373214d19c1e5a91ec32550e995` |
| z80 | ACK Pascal | 17126 | 11.149 | `7e1bd2a68bf2bd0539fae496d599744f6ee534aeb2276be6df349477b7f4911e` |

In each set of six replays, two cold boots completed successfully.
The missing sensor, wrong chip ID, held SCL, and held SDA produced errors.
The replay checked a released bus after each held line was disconnected.

Chromium opened all ten new routes. Two CrispBASIC ZIPs exported with
SDO grounded rebuilt on Eater and Z80, imported against their captured
schematics, read the same values at 0x76, and rejected 0x77.
