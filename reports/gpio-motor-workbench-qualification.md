# Combined GPIO and L293D qualification on Uno, Nano and 65C02

All five languages ran twice from cold boot on each board. A press
and release with contact rebound unlocked the sequence. Each run
checked LED current under load, the digital pulse, the three 25% duty
pulses, the zero-duty gap and the two contiguous full-duty frames.
The simulated motor accelerated in both directions. The three
enabled states were forward, reverse and brake, with coast before
reversing and after braking.

Each image also ran with a held button, a stalled timer during the
first LED PWM pulse and a stalled timer during forward motion.
A held button left the bridge disabled. A stalled timer during a pulse
left the LED low and prevented motor motion. A forward-motion timer
fault left the bridge disabled. Direction changes occurred with
enable low. On 65C02, the replay verifies Timer 1 tick counts.

Chromium opened all 15 board and language choices from the shared card.
Three edited CrispBASIC projects exported, compiled, imported and
replayed, with the edited serial receipt observed in the simulator.
[Wiring, build commands, and source directories](../docs/gpio-motor-workbench.md)

## Compiler and simulator inputs

| Tool | Revision, version or executable SHA-256 |
| --- | --- |
| ACK AVR | `e4a1c590e75bab5fbc38f79671c2e8a51b11e97376631e4e6324a074f5e3ad88` |
| ACK Eater | `8afce4db7b75be7c674ccab033fc704bd032706338656493dcfe7d54a497d011` |
| AVR GCC | 7.3.0 |
| LLVM-MOS Eater | `a40207a371b60ff787ece46817d9c0f62eada719` |
| CrispBASIC SDK | `2a64e7143e82729424cb97d3eec28dbebc976e0e` |
| CrispLogo compiler | `d641270155a943ecf41bdf2d515ac05ab51095b6c03336b778b40947e858c300` |
| Cowgol C generator | `cd3a20cebc4872c85c71d78d320f0c012e2d08e0` |
| bw-board | `af38f0f266724f9b13e557e9f12afa7bafdeb387` |
| bw-circuit-ui | `ac8a1d98774287d2abf284420059e7f02f4a38cf` |

## Firmware images

Uno and Nano share ATmega328P firmware. On 65C02, the two ACK images
use G-Pascal and the other three use Eater. Measurements use the
Brickwright wired simulator. Intel HEX hashes use LF line endings.

| Build profile | Gallery file | File bytes | SHA-256 |
| --- | --- | ---: | --- |
| Uno and Nano | `crispbasic.hex` | 11732 | `b99d06ece2aaf9232adb466fa3fee46919ff1981022846cd71a125bf46acaa4d` |
| Uno and Nano | `logo.hex` | 49396 | `f5c9b91e663ba057cf9a0d573ad9f6e0077ef3089f7ce8620484f4a0fab57132` |
| Uno and Nano | `cowgol.hex` | 14900 | `352497dc91531e0ae52f2f064186110aa4f7cafabdd10a6f7fac76ea94e2074d` |
| Uno and Nano | `ack-basic.hex` | 44586 | `3ed295861a6bf796fb47bcdb036b9459db2fdefceff7507e459b00107b800bec` |
| Uno and Nano | `ack-pascal.hex` | 33102 | `82fe821525d7b2d30ee83d0934de868b10e87114b37e97d096d0e15084824da5` |
| 65C02 with W65C22 | `crispbasic.bin` | 32768 | `174a052fb93367273e7b1157301b92004f2a90c92ddde92d0ada8bff68ebb9f3` |
| 65C02 with W65C22 | `logo.bin` | 32768 | `4cfc75dba95a23696ac220d3292901607affb2c6c873e530270afaa9634ebaf1` |
| 65C02 with W65C22 | `cowgol.bin` | 32768 | `23c8a1c9d0c8e4feba21e5817e486cebffc78f298d1a8c01298217b8f9ae61cd` |
| 65C02 with W65C22 | `ack-basic.bin` | 32768 | `c51abe84dbb8f8f6744810a0306c7b4163f5bdf231115dc578b08d80bcc2cc2a` |
| 65C02 with W65C22 | `pascal.bin` | 32768 | `7ccaf5fb4ed6f169f14871428ac1ddf41dd2e617f22f86dafc45461b608aeb2e` |
