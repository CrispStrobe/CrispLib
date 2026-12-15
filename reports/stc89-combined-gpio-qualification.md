# Combined shift registers, display, and TMP36 on STC89C52RC

The Circuit lesson uses the whole STC89 Port 1. The 74HC595, 74HC165,
and MCP3008 share a clock. The ADC stays deselected during the shift
operations. The 74HC595 output latch stays fixed during ADC reads.
[Wiring, source programs, and build commands](../docs/stc89-gpio-peripherals.md#combined-digital-and-analog-workbench)

## Toolchain and simulator

| Tool | Revision, version, or executable SHA-256 |
| --- | --- |
| ACK mcs51 executable | `34c87fc81bc8b1a94e28422a3127cfd7641a3118f80d7ec791e6f79d75c39ae0` |
| CrispBASIC SDK | `2a64e7143e82729424cb97d3eec28dbebc976e0e` |
| CrispLogo compiler | `a99d45209d19061ae7804a2566294b3a3226340c` |
| Cowgol compiler checkout | `cd3a20cebc4872c85c71d78d320f0c012e2d08e0` |
| SDCC | 4.2.0 #13081 |
| bw-board | `af38f0f266724f9b13e557e9f12afa7bafdeb387` |
| bw-circuit-ui | `ac8a1d98774287d2abf284420059e7f02f4a38cf` |

## Firmware images

| Language | Bytes of the 8,192-byte flash | Gallery Intel HEX SHA-256 |
| --- | ---: | --- |
| ACK EM BASIC | 7822 | `9d3639ca431e16fae991ad4e0b6f6582daa70f5ed5d700975437f708e1c69c4b` |
| CrispBASIC | 8068 | `14f65cd2806b52112e8bfc84d39da3148d10cade8d9b4435f15f19380d44402a` |
| CrispLogo | 7368 | `33e98b7ddcb939ad16891664965170e4e38d9a6bc4b5395d525d92eff99ce992` |
| Cowgol | 8113 | `b2f0140b5f5bf0a3c25b6228058d2191996bc103dc0ee81a0b50d05a9f00ce1e` |
| ACK Pascal | 6758 | `05257bb762580137be1d2a25c14dbed02f8fad66b05cead84236668b84868f58` |

## Circuit results

Each native image passed five wired simulator runs. Both cold boots
started with 0xA5 on the output LEDs and matched the input straps. The
seven-segment display lit the segments for **A** (0x77), then cleared and
stayed clear through ADC reads. The two cold boots each stepped the
TMP36 from 0.75 V to 0.40 V and read ADC codes 153 and 82. The gallery
run held the input steady and read 153 twice. Changing one input strap
stopped the program before an ADC read. Grounding DOUT before the
second ADC read produced `BUS ERROR`.

Chromium passed all five language selections from the shared Circuit
card. An edited CrispBASIC project also passed ZIP export, build,
firmware result import, and the same wired replay. All measurements
were made in the simulator.
