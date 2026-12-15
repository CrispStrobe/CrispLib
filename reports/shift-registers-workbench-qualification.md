# Shift-register and display workbench qualification

The 74HC595 and 74HC165 use a shared clock on all ten board choices.
The wired simulator replay verified a matching output latch and LED
current mask for 0xA5, then 0x77 for the digit **A**, then 0x00.
The 74HC165 returned 0xA5. Grounding its H input changed the first bit
and produced a bus error while the first output pattern remained
visible. These checks passed for all 50 board and language combinations.

Chromium opened all 50 choices from the same Circuit card and returned
the expected firmware and schematic for each. All nine new CrispBASIC
recipes passed an edited ZIP round trip. The rebuilt programs held each
pattern for 125 ms and replayed after importing the result onto the
exported circuit. The pre-existing STC89 recipe was covered by the
gallery and native firmware replay. All measurements used simulators.
[Pin assignments and source directories](../docs/shift-registers-workbench.md)

## Compiler and simulator inputs

- CrispBASIC SDK `2a64e7143e82729424cb97d3eec28dbebc976e0e`.
- CrispLogo compact C89 `a99d45209d19061ae7804a2566294b3a3226340c`.
- Cowgol C generator `cd3a20cebc4872c85c71d78d320f0c012e2d08e0`.
- Cowgol EM22 `5ce58e2f` for Z80, built with the native musl provider.
- ACK Thumb for STM32, micro:bit V2 and Pico. Pico 2 wraps the separately
  linked ACK firmware with its RP2350 SDK startup.
- ACK AVR for Uno and Nano, ACK CP/M for Z80, and ACK Eater for the
  G-Pascal VIA routes. On 65C02, CrispBASIC, CrispLogo and Cowgol use Eater.
- Wired simulator bw-board `af38f0f266724f9b13e557e9f12afa7bafdeb387` and
  bw-circuit-ui `ac8a1d98774287d2abf284420059e7f02f4a38cf`.

## Gallery firmware

Uno and Nano share the ATmega328P images and use separate schematics.
Intel HEX hashes use the gallery's LF line endings.

| Board | Language | Gallery file | File bytes | SHA-256 |
| --- | --- | --- | ---: | --- |
| Uno R3 and classic Nano | CrispBASIC | `crispbasic.hex` | 12736 | `99d8f9cf3eb03e23b50ae11daf2aaebb33d7cdd507d21c2575f48018be084cea` |
| Uno R3 and classic Nano | CrispLogo | `logo.hex` | 38772 | `512dd8525499296b81219418cb20a280c1d02cb58c2a579b928921d1a15b666e` |
| Uno R3 and classic Nano | Cowgol | `cowgol.hex` | 14740 | `ca7eae182e8ecbd94b25aead6c04814aab32440c1c1c1b289bbcfb6c6af092c7` |
| Uno R3 and classic Nano | ACK EM BASIC | `ack-basic.hex` | 63730 | `0716cf80a003e8df3b05a5aeda7c4580d4045df3c60343dd795447623d3744ef` |
| Uno R3 and classic Nano | ACK Pascal | `ack-pascal.hex` | 57866 | `47b455984239e1334f207c68ad884750e01d89ebb343f1da0bee906c412175a8` |
| Pico | ACK EM BASIC | `ack-basic.uf2` | 154112 | `450f766f50a871193adf73f0e8b6c07092e978b6d90f7ca87eb4441f22e4f2ca` |
| Pico | CrispBASIC | `crispbasic.uf2` | 32768 | `8f43c51967f5858e9fe8a8e67ac243ca0bc015e3f29eccd1aa04924aef27ee37` |
| Pico | CrispLogo | `logo.uf2` | 63488 | `22dbbd4681d7c5172583c5d57702cfd4ca3cb7f47ce14d2e0e28fb6e4d38fb0d` |
| Pico | Cowgol | `cowgol.uf2` | 33280 | `f224f64bc38f99d8645b3d3154467c7f6ca56a62a8408d347d233bf8c517b33d` |
| Pico | ACK Pascal | `pascal.uf2` | 120320 | `f094ea1bfdf806a74ffa668c54614627f7d9ddd58aec2c0dd32916d409f5f03e` |
| Pico 2 | ACK EM BASIC | `ack-basic.elf` | 107240 | `2a3a0781ff3d8114fc9bba9e8d7cbdc8f320f6bdb445276a1cfec2bb1f17ad93` |
| Pico 2 | CrispBASIC | `crispbasic.elf` | 44496 | `d0e7a9e2a9cd9f9da3f34449642b498dc3a668064090170d21835474268cffb4` |
| Pico 2 | CrispLogo | `logo.elf` | 65104 | `3ec7a4b2535def6b0e0bed377db14742d8753c65a18b298d7c19c23b13206f70` |
| Pico 2 | Cowgol | `cowgol.elf` | 45284 | `1410c75e382ba9e3aa58e9875f398a18d133b2c2773699e07115ff517a76eb5b` |
| Pico 2 | ACK Pascal | `pascal.elf` | 90312 | `27e9284d7ffeec0d2b9ed8de9ebc168ba53c41151a770e82335e4f22ca1833cd` |
| micro:bit V2 | ACK EM BASIC | `ack-basic.hex` | 97536 | `2c83c92acde350c8e5f016044d71c2d2cdfb583fb5163e08953616fa9f047bbc` |
| micro:bit V2 | CrispBASIC | `crispbasic.hex` | 17676 | `3a023b34b98dc83ffd6ea68d5668e9651f4bce006c6315005107726fa0beab78` |
| micro:bit V2 | CrispLogo | `logo.hex` | 39880 | `830dc46dded0d5327458f7968da9e41bd63f1468dfb653e426c621ee6ce12427` |
| micro:bit V2 | Cowgol | `cowgol.hex` | 18284 | `ba873f0edf7031179e4453e013602ced1b6a006f0eed72f408fdc566a2d358cd` |
| micro:bit V2 | ACK Pascal | `pascal.hex` | 97536 | `5e0b5d8774f9ecdcddb420579d67a0813351d863c28ac49213eb94bf1439a347` |
| STM32F030 | ACK EM BASIC | `ack-basic.bin` | 9684 | `20e5bf7c0bc9be187ce8721718105c7f7a94cb9390070dbc7e797f1332ff559a` |
| STM32F030 | CrispBASIC | `crispbasic.bin` | 4972 | `eedbd1f3b55c78fbe0a432f5ef2096f4baccb5d73e6dd13ca1553f90c3b48f12` |
| STM32F030 | CrispLogo | `logo.bin` | 11900 | `dbae8ec563c072430c37dc579ebd0bf44297f949f34993bc591e7fcd124e7168` |
| STM32F030 | Cowgol | `cowgol.bin` | 5996 | `45b2bda63159ca633cb5ceb18945418557e77290cf3f7353b534ea255d1cee52` |
| STM32F030 | ACK Pascal | `pascal.bin` | 9684 | `815497fa7a85bc22afc30fb9ead7734f607e4da071404e6b307aaf061440c6a6` |
| STM32G030 | ACK EM BASIC | `ack-basic.bin` | 9680 | `0741a9fe7d010102c1006bcfa449e3e145056ec0dec541d9d0a42c948b53477f` |
| STM32G030 | CrispBASIC | `crispbasic.bin` | 4964 | `d6cb279bbfc9d3055b93005bc31c7f49e658f9a6dfa1219e8060ce0c4f0239b3` |
| STM32G030 | CrispLogo | `logo.bin` | 11888 | `f92d127336fb9f15b8a2ee72df2ba6bdd12f0363e165e5cf120b8f7080eb36f9` |
| STM32G030 | Cowgol | `cowgol.bin` | 5988 | `f6f60ae990cf3de4526b5e6f55d4dd7ccbc8e386422f0a3f1bb4f9565b5f6e46` |
| STM32G030 | ACK Pascal | `pascal.bin` | 9680 | `dc6e4ab9b00c9c0e4c6abc8b2b2e8b45977fcaf7dbf6aa3f294bd0b9d17486cb` |
| STC89C52RC | ACK EM BASIC | `ack-basic.ihx` | 17908 | `4496d693f6bab4a5a51c2ccf77b8970c964c0234611e19d138dbe95641ad0423` |
| STC89C52RC | CrispBASIC | `crispbasic.ihx` | 16826 | `d5da31e4e328848c437688ff19374ee442d283c4bddf80ebc2df636a61c187fd` |
| STC89C52RC | CrispLogo | `logo.ihx` | 14914 | `f5da21905b2bbcf2c01796852b46ba8bec8e046280178053d94f0d9abe1c8120` |
| STC89C52RC | Cowgol | `cowgol.ihx` | 19492 | `42fc55c2d11261e3262637080cdab38a06c2ecd979e49a4dc905178d1fae817c` |
| STC89C52RC | ACK Pascal | `pascal.ihx` | 15646 | `5c4f04d253084882f205bd16d7047c43e853dbcbd689c3abb2bc1fe5fd7bc603` |
| 65C02 with W65C22 | ACK EM BASIC | `ack-basic.bin` | 32768 | `5b31dffbd721e2fc4538a67c0ee6883682db90b4d27ad28a5b3524fb1e638967` |
| 65C02 with W65C22 | CrispBASIC | `crispbasic.bin` | 32768 | `fe124445a6128100636cd077b543aa3194c8689ddb80fab41398b9d286a091af` |
| 65C02 with W65C22 | CrispLogo | `logo.bin` | 32768 | `6bda499dbc31fde1cbd5ae282c75a114ae9059bdbfceb669edec6b36ba946927` |
| 65C02 with W65C22 | Cowgol | `cowgol.bin` | 32768 | `4522f78de0e81e04109f186b3ac9da1597feedc090b3240ead3199671b21f058` |
| 65C02 with W65C22 | ACK Pascal | `pascal.bin` | 32768 | `4523cdb029a56ae7e7ec41af49fb41afb2c648d1637c9094b3da151b9f3cad19` |
| Z80/CP/M | ACK EM BASIC | `ack-basic.com` | 16667 | `d1ab2f0420084a0e4b57fed2328de72299027c9ea573b59af06b611998505ff4` |
| Z80/CP/M | CrispBASIC | `crispbasic.com` | 12108 | `490f6b7a9cf39ce5aacf07d1cba703d05becc0f70f5847e42a48b7bac14d4b46` |
| Z80/CP/M | CrispLogo | `logo.com` | 32577 | `80a95ce4bba653d3db68fb6adcd17e0c76986fb89ccb2162752030d6c65b16ce` |
| Z80/CP/M | Cowgol | `cowgol.com` | 8479 | `a9134629784bd3d505da0f731d1c6b009fbf04a133968055fc5a33f80e6fe6bc` |
| Z80/CP/M | ACK Pascal | `pascal.com` | 10009 | `2fe683ba0810f96f0e67855cc331891657e7ba8502505223fc57c52a547553df` |
