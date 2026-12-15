# Continuous button and LED qualification

The eight added Circuit board choices reuse the qualified GPIO schematics
and run the same three-sample debounce cycle until the user powers off
the circuit. The [board guide](../docs/continuous-button-led.md) shows the
pin maps and build commands. This report covers wired simulator behavior.

## Compiler and runtime inputs

- CrispLogo compact C89 `a99d45209d19061ae7804a2566294b3a3226340c`.
- CrispBASIC SDK `2a64e7143e82729424cb97d3eec28dbebc976e0e`.
- Cowgol C generator checkout `cd3a20cebc4872c85c71d78d320f0c012e2d08e0`.
- ACK Eater compiler `41041488f2280831f81fe7b662deb83cb4daf24c`. The two
  ACK consumers boot the G-Pascal preset. The other three use Eater.
- Wired simulator bw-board `af38f0f266724f9b13e557e9f12afa7bafdeb387` and
  bw-circuit-ui `ac8a1d98774287d2abf284420059e7f02f4a38cf`.

## Results

Each board and language ran twice from cold boot and with an open button,
an open LED, and a power-off while the LED was lit. Three press and
release cycles completed in each cold boot. Both fault circuits
preserved the expected electrical state, and the simulator reported zero
LED current after power-off. The comparison used pin levels and branch current.

| Board | Languages | Wired runs |
| --- | ---: | ---: |
| Uno R3 | 5 | 25 |
| Classic Nano | 5 | 25 |
| Pico | 5 | 25 |
| Pico 2 | 5 | 25 |
| STM32F030 | 5 | 25 |
| STM32G030 | 5 | 25 |
| 65C02 with W65C22 | 5 | 25 |
| Z80/CP/M | 5 | 25 |

The Chromium chip picker opened all 50 choices, including the ten
previously qualified micro:bit and STC89 choices. Eight edited
CrispBASIC ZIPs, one per added board, rebuilt and ran after importing
their result files onto the captured schematics. The edits increased
the delay between press samples from 4 ms to 6 ms.

## Firmware images

Uno and Nano share the five ATmega328P images and each uses its own schematic. The gallery stores Intel HEX with LF line endings.

| Build profile | Image | Bytes | SHA-256 |
| --- | --- | ---: | --- |
| avr | `ack-basic.hex` | 34610 | `cff3929130dea3bfde4b54ee71bdebdd5256ed269c5826c0bbfbf50c7eebbb2a` |
| avr | `ack-pascal.hex` | 28870 | `3edde30c981bf78463ddc012234b479158d5e66cc974316f8b412f6a44847f6b` |
| avr | `cowgol.hex` | 10216 | `c96d3a59046f6bdd4d53b010ff645a5135a9498085efd32e50c346b6ca9e17d4` |
| avr | `crispbasic.hex` | 8080 | `900b82c540cc6fab6bd09ee0402932dc2fc3988a04405eb673b07d173f0fb22d` |
| avr | `logo.hex` | 28068 | `d669a533375e174cd48de264947ede9dba7010811764b5486c841926a9d5875f` |
| pico | `ack-basic.uf2` | 155648 | `836ea0b4cf66f5931904d3c50de69dad108f6e7ad2f684e3e13872ca0651c38c` |
| pico | `cowgol.uf2` | 33792 | `56266a3d779b10dd6ba49f1fd5f0e96716462e86de5d39aecc829cd4563c9e73` |
| pico | `crispbasic.uf2` | 33280 | `086054183cae6d5605067a2571067a515d10ca01e33ef5b66b9caab88567d8a2` |
| pico | `logo.uf2` | 59392 | `91bfd196e73669f83d739e709e4796864aff7c19b97b93dfe06c8d48edcedeb3` |
| pico | `pascal.uf2` | 120832 | `6bed492b8235624f201d9e4c68a35339946e65a14cde870e082ceba239b24a3b` |
| pico2 | `ack-basic.elf` | 107960 | `1489c963ff2e6be0b9c3f8e86a9ff086e10e931807b968fa73f9729714d64322` |
| pico2 | `cowgol.elf` | 45632 | `55b6db880ec5b01dbf0dbf9a9f4a744b9b24edd12acf36ac3675ca98a84e69a4` |
| pico2 | `crispbasic.elf` | 44768 | `bcd6955fcee8416a28f58080131df7e624564567e7b3bb56a647551590389cf4` |
| pico2 | `logo.elf` | 63024 | `38714075b57d428c75b72852effb17138958cbdc0cb7550708227156b2cfb56f` |
| pico2 | `pascal.elf` | 90680 | `d5c8c2d356574efeb5f5d468e7fa57473ce9a9488610de78ba47c89ac07405d2` |
| stm32f030 | `ack-basic.bin` | 9768 | `699fc730809d7c626028bf6fb0dccb7e405c565680d6733a2f2f842329205e5f` |
| stm32f030 | `cowgol.bin` | 6264 | `149a5ef5103543c95efc384faec3236613a17f39e73a249e10871db1cc3289c5` |
| stm32f030 | `crispbasic.bin` | 4792 | `d8645da85b8945e90a4b813c06d67d0f353f8ee67b8c5292c52df90a7fc54052` |
| stm32f030 | `logo.bin` | 11840 | `c470bc44828194a9aa2088b9d841c8e2a0e9935e02a44d7e8b279e47da3afa79` |
| stm32f030 | `pascal.bin` | 9768 | `d3a55814a4f3a40bd7ea428cc5c325f90c15831cf3c8bbe9978c0a103a467b12` |
| stm32g030 | `ack-basic.bin` | 9764 | `229dd766f89796fa508e99accfd3e52bac429efc2678646b6d6f5500c73b20ad` |
| stm32g030 | `cowgol.bin` | 6256 | `202d032c0e5a362673c9f916b0793da5b56e6be22109bb99789b84533a39b308` |
| stm32g030 | `crispbasic.bin` | 4784 | `c68372f20ea136038c492262a8f1b6418bd40ef8eb2dde9eae28dda07778eed2` |
| stm32g030 | `logo.bin` | 11828 | `f8e986b376ce3b752509e912bdc3fe9a9bc3f4536e118be4d0ce7892639890b3` |
| stm32g030 | `pascal.bin` | 9764 | `1f5a73e709957344a1b01793e5ada465d211f272e918e2ab32f5ed74efbb4147` |
| via | `ack-basic.rom` | 32768 | `54d5ac16648446433af202b1ac3479a5e25216f883256a0d6a69c0f504026799` |
| via | `cowgol.rom` | 32768 | `5a378acc84d375851b1e330407fc3bcdf454e03a53121a055231a9b866070dd8` |
| via | `crispbasic.rom` | 32768 | `e5b4dcb13e07ce46743a3148454100501d1035bd042d72547afe9348234fbe50` |
| via | `logo.rom` | 32768 | `d272566ada8b27783c9836e54d10a9a5d82ab837b8cf9388584beda55304e521` |
| via | `pascal.rom` | 32768 | `71d5c428955f4e2323b53f0a4a183382ea7cf32e75c22071e5c4cb149311355e` |
| z80 | `ack-basic.com` | 13520 | `c2078f492f687f73a7586d2462d9c330f0535011b40a617cc2edbdea15538637` |
| z80 | `cowgol.com` | 4817 | `3483fa03d5790d9e4275568f8f262cebbde6f233989ffe9576d44d6deee907a1` |
| z80 | `crispbasic.com` | 9946 | `5a791d3d3f8f80aaf1dca59d5740feb35632557a6c7dd4cd00a03b986f0418a8` |
| z80 | `logo.com` | 21858 | `b3d8e71d56b7d239adf047c8e0bf54f0a9315f739c0f3bd621f134c8a51dd33b` |
| z80 | `pascal.com` | 10218 | `795eee00ff55da443290888f35188d4ac26c04a25b7a94574756fb12989be5e7` |
