# GPIO and motor workbench on all ten board choices

The fifteen added micro:bit V2, STC89C52RC and Z80/CP/M combinations
each ran with a normal press and release and a held button.
The simulator verified the illuminated LED's branch current, the
25% PWM pulses, forward and reverse motion, brake, and coast. It
measured enable low at reset and before direction changes. A held
button kept enable low and prevented motor motion.

The STC89 uses an inverter on P1.6 so the high reset state holds
enable low. Its flash budget limits the example to the three 25%
pulses. The Cowgol image fits in 8,161 bytes. ACK EM BASIC uses the
existing polled application stack configuration. The Z80 shared
latch check verified that motor commands preserve the LED bit and
that LED writes preserve the motor bits. CrispLogo's CP/M interpreter
adds about 20 ms between separately issued commands and delays.

Chromium selected all 50 board and language routes from the shared
card. One edited CrispBASIC project per new board built offline and
replayed from its imported firmware payload.
[Source and wiring](../docs/gpio-motor-workbench.md) ·
[Prior AVR and 65C02 qualification](gpio-motor-workbench-qualification.md)

## Inputs

- CrispBASIC SDK `2a64e7143e82729424cb97d3eec28dbebc976e0e`.
- CrispLogo compact compiler `a99d45209d19061ae7804a2566294b3a3226340c`.
- Cowgol C generator `cd3a20cebc4872c85c71d78d320f0c012e2d08e0`.
- Cowgol Z80 EM22 compiler `5ce58e2fdeb5c579fc8ee22c49e64ffa4df7f361`.
- ACK Thumb, ACK mcs51, ACK CP/M, SDCC 4.2.0 and Arm GNU Toolchain.
- bw-board `af38f0f266724f9b13e557e9f12afa7bafdeb387` and
  bw-circuit-ui `ac8a1d98774287d2abf284420059e7f02f4a38cf`.

## Gallery firmware

Image hashes use the exact gallery file bytes with LF line endings in
Intel HEX. All hardware observations above are simulator measurements.

| Board | Firmware file | File bytes | SHA-256 |
| --- | --- | ---: | --- |
| micro:bit V2 | `ack-basic.hex` | 94376 | `4a8cab667a66a0c3e5468b69ca2d8e91b9e136686d9e35c88a5940976ca97ef1` |
| micro:bit V2 | `crispbasic.hex` | 16768 | `8d4b015ce2035bddc45686c96b9bc9b387f82c2834e97fc73342ea01c20af039` |
| micro:bit V2 | `logo.hex` | 42580 | `9eb74c92725be743185b8f44524d29be4378e3e221e1504b08dd46aad08c72eb` |
| micro:bit V2 | `cowgol.hex` | 19208 | `aca58b70e99d3e2f38818d63aee8f046a25fe414e257403684e40ac662b91ea3` |
| micro:bit V2 | `pascal.hex` | 94376 | `c0e267de7a1cf46898914f3ed5d557570e57c2ecbf936a4cd7811cd1f0ea28ee` |
| STC89C52RC | `ack-basic.ihx` | 20330 | `732e040c6e81f1ba8f6947a96af2feed6fd4d394f213ef8a05b0fe9ec2e25c4c` |
| STC89C52RC | `cowgol.ihx` | 19538 | `cb4c489e454060464a7132138e40e8c6ae505494b4205d41f9fe7eaddd3f0ada` |
| STC89C52RC | `crispbasic.ihx` | 18174 | `e2366b72f2008f06df422a8746ab3718a5e50f64e9e0180a0ccee2732a137624` |
| STC89C52RC | `logo.ihx` | 15140 | `847eec831ab0fbe7abd6a2cfbcf1f0427af3f45d6c5c21a916c7a84eacb37e72` |
| STC89C52RC | `pascal.ihx` | 18036 | `4191e31c303e9769130e6405467bf331581d3b57981f56b5355bd24e57a1a15a` |
| Z80/CP/M | `ack-basic.com` | 15262 | `60e5735b0bd301c89ff8f53e7bccbcb0dca99983247ab854cdf7b66cda8c1a86` |
| Z80/CP/M | `crispbasic.com` | 13452 | `824a4e4cf3e55eeb2cd6934157de799c567104637c547d2c617ebd484fcb67b0` |
| Z80/CP/M | `logo.com` | 34969 | `9d7bc95b15dd52dad77697523666b9ed1adb65c6f016189458a36a178059b1e4` |
| Z80/CP/M | `cowgol.com` | 6309 | `7231ffd2f6116319e99aa4c86e3de432ee43df163f75935591d3b6e56698c7ba` |
| Z80/CP/M | `pascal.com` | 7607 | `0352666f69c8ba0af9d60f7f79d727a4f6e67852a16c7788f9e5f876c15029f9` |
