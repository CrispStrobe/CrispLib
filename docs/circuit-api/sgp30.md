# SGP30 raw gas signals

Read the raw hydrogen and ethanol signals, with CRC checked for both words.

## How it works

The sensor responds to gases and reports raw hydrogen and ethanol signals. The chip sends a CRC for each word, which the driver checks before accepting the sample.

## How to use it

The example uses a 7-bit address of 0x58. Match the module voltage and pull-ups to the selected controller.

Read both channels from the same snapshot. Treat the results as raw sensor signals; compare changes over time under consistent conditions. The raw driver supplies neither calibrated gas concentration nor an air-quality index.

[Set up the Circuit library](README.md) · [Platform coverage](../circuit-platforms.md)

## Quick start

Choose your language. A negative return is an error. Read functions return the reading directly.

<details>
<summary>ACK EM BASIC</summary>

```basic
10 SCL%=19: SDA%=18: ADDRESS%=88
20 CALL clbsgp30sample(SCL%, SDA%, ADDRESS%, RESULT%)
30 IF RESULT% < 0 THEN 9000
40 BYTEINDEX%=0
50 CALL clbsgp30hydrogenbyte(BYTEINDEX%, RESULT%)
60 IF RESULT% < 0 THEN 9000
70 BYTEINDEX%=1
80 CALL clbsgp30hydrogenbyte(BYTEINDEX%, RESULT%)
90 IF RESULT% < 0 THEN 9000
100 PRINT RESULT%
110 END
9000 PRINT RESULT%
9010 END
```

</details>

<details>
<summary>CrispBASIC</summary>

```basic
REM USE CRISPLIB sgp30
scl% = 19
sda% = 18
address% = 88
result% = FNCircuitSgp30Sample(scl%, sda%, address%)
IF result% < 0 THEN ERROR 100, "Circuit call failed"
byteindex% = 0
result% = FNCircuitSgp30HydrogenByte(byteindex%)
IF result% < 0 THEN ERROR 100, "Circuit call failed"
byteindex% = 1
result% = FNCircuitSgp30HydrogenByte(byteindex%)
IF result% < 0 THEN ERROR 100, "Circuit call failed"
PRINT result%
END
```

</details>

<details>
<summary>CrispLogo</summary>

```logo
to demo
  ; scl = 19, sda = 18, address = 88
  make "result (clsgp30sample 19 18 88)
  if :result < 0 [print :result stop]
  ; byte index = 0
  make "result (clsgp30hydrogenbyte 0)
  if :result < 0 [print :result stop]
  ; byte index = 1
  make "result (clsgp30hydrogenbyte 1)
  if :result < 0 [print :result stop]
  print :result
end
demo
```

</details>

<details>
<summary>Cowgol</summary>

```cowgol
include "cowgol.coh";
include "circuit.coh";
include "peripherals.coh";
var result: int16;
# scl = 19, sda = 18, address = 88
result := ClSgp30Sample(19, 18, 88);
if result < 0 then ExitWithError(); end if;
# byte index = 0
result := ClSgp30HydrogenByte(0);
if result < 0 then ExitWithError(); end if;
# byte index = 1
result := ClSgp30HydrogenByte(1);
if result < 0 then ExitWithError(); end if;
print_i16(result as uint16); print_nl();
```

</details>

<details>
<summary>ACK Pascal</summary>

```pascal
program demo(output);
var result: integer;
function ClSgp30Sample(scl, sda, address: integer): integer; extern;
function ClSgp30HydrogenByte(byteindex: integer): integer; extern;
begin
  { scl = 19, sda = 18, address = 88 }
  result := ClSgp30Sample(19, 18, 88);
  if result < 0 then halt;
  { byte index = 0 }
  result := ClSgp30HydrogenByte(0);
  if result < 0 then halt;
  { byte index = 1 }
  result := ClSgp30HydrogenByte(1);
  if result < 0 then halt;
  writeln(result:1)
end.
```

</details>

## Functions

### Sgp30Sample(scl, sda, address)

Acquire and cache a snapshot. Returns 0. Read the cached bytes before sampling another sensor.

- `scl` — Circuit pin number for the I²C clock.
- `sda` — Circuit pin number for I²C data.
- `address` — Unshifted 7-bit I²C address.

<details>
<summary>See calls in each language</summary>

| Language | Example call | Result |
| --- | --- | --- |
| ACK EM BASIC | `CALL clbsgp30sample(SCL%, SDA%, ADDRESS%, RESULT%)` | `RESULT%` |
| CrispBASIC | `result% = FNCircuitSgp30Sample(scl%, sda%, address%)` | `result%` |
| CrispLogo | `make "result (clsgp30sample :scl :sda :address)` | `:result` |
| Cowgol | `result := ClSgp30Sample(scl, sda, address);` | `result: int16` |
| ACK Pascal | `result := ClSgp30Sample(scl, sda, address);` | `result: integer` |

</details>

### Sgp30HydrogenByte(byte_index)

Raw hydrogen signal. Return byte 0 (low) or byte 1 (high) from the current snapshot.

- `byte_index` — 0 for the low byte, 1 for the high byte.

<details>
<summary>See calls in each language</summary>

| Language | Example call | Result |
| --- | --- | --- |
| ACK EM BASIC | `CALL clbsgp30hydrogenbyte(BYTEINDEX%, RESULT%)` | `RESULT%` |
| CrispBASIC | `result% = FNCircuitSgp30HydrogenByte(byteindex%)` | `result%` |
| CrispLogo | `make "result (clsgp30hydrogenbyte :byte_index)` | `:result` |
| Cowgol | `result := ClSgp30HydrogenByte(byte_index);` | `result: int16` |
| ACK Pascal | `result := ClSgp30HydrogenByte(byte_index);` | `result: integer` |

</details>

### Sgp30EthanolByte(byte_index)

Raw ethanol signal. Return byte 0 (low) or byte 1 (high) from the current snapshot.

- `byte_index` — 0 for the low byte, 1 for the high byte.

<details>
<summary>See calls in each language</summary>

| Language | Example call | Result |
| --- | --- | --- |
| ACK EM BASIC | `CALL clbsgp30ethanolbyte(BYTEINDEX%, RESULT%)` | `RESULT%` |
| CrispBASIC | `result% = FNCircuitSgp30EthanolByte(byteindex%)` | `result%` |
| CrispLogo | `make "result (clsgp30ethanolbyte :byte_index)` | `:result` |
| Cowgol | `result := ClSgp30EthanolByte(byte_index);` | `result: int16` |
| ACK Pascal | `result := ClSgp30EthanolByte(byte_index);` | `result: integer` |

</details>

## Tested boards and languages

| Execution route | Board profiles | Languages | Scope and evidence |
| --- | --- | --- | --- |
| Hosted Circuit | Arduino Uno R3, Arduino Nano (classic), Raspberry Pi Pico (RP2040), micro:bit breakout, STM32F030F4, STC89C52RC | All five | Named portable APIs. See below for native-only methods. [Replay and setup](../circuit-platforms.md#circuit-editor-chip-choices) |
| Native simulator | STC89C52RC | All five | Dedicated STC89C52RC fixture per sensor with level translation and two cold boots per image. Covers address NACK, device ID, readiness, CRC, and VEML7700 bus timing. [Replay and setup](../stc89-sensor-snapshots.md) |
| Native simulator | Raspberry Pi Pico (RP2040) | All five |  [Replay and setup](../i2c-sensor-snapshots.md) |
| Native simulator | STM32F030F4, STM32G030C6 | All five |  [Replay and setup](../i2c-sensor-snapshots.md#native-stm32-sensor-firmware) |
| Native simulator | Eater 6502 with W65C22 | CrispBASIC, CrispLogo, Cowgol |  [Replay and setup](../i2c-sensor-snapshots.md#native-w65c22-sensor-roms) |
| Native simulator | Arduino Uno R3, Arduino Nano (classic) | All five | Native ATmega328P snapshot fixture with 3.3 V pull-ups and measured I²C timing. [Replay and setup](../atmega328p-sensor-snapshots.md) |
| Native simulator | G-Pascal 65C02 with W65C22 | ACK EM BASIC, ACK Pascal |  [Replay and setup](../i2c-sensor-snapshots.md#native-w65c22-sensor-roms) |
| Native simulator | micro:bit V2 | All five | Qualified with the published LabWired TIMER correction and bw-board GPIO bridge. The gallery and both pins are on CrispWright main. [Replay and setup](../microbit-v2-sensor-snapshots.md) |
| Native simulator | Z80/CP/M with port latch | All five | Two cold boots and four injected faults per language on the 7.3728 MHz latch board, with measured Standard-mode bus timing. [Replay and setup](../z80-sensor-snapshots.md) |
| Native simulator | Raspberry Pi Pico 2 (RP2350) | All five | Checks native sensor snapshots, repeated starts and bus timing, incorrect color sensor ID, a not-ready reply, and both SGP30 CRC bytes. [Replay and setup](../i2c-sensor-snapshots.md#use-the-examples) |
| Native simulator | Raspberry Pi Pico (RP2040), Raspberry Pi Pico 2 (RP2350) | All five | Read raw hydrogen and ethanol signals after the measurement delay. Check both CRC bytes with independent corruptions. [Replay and setup](../pico-i2c-sensor-cards.md) |
| Native simulator | Arduino Uno R3, Classic Arduino Nano | All five | Checks the separate 1.8 V sensor rail, acquisition delay, raw hydrogen and ethanol signals, and both CRC bytes. [Replay and setup](../avr-i2c-sensor-cards.md) |
| Native simulator | STM32F030F4, STM32G030C6 | All five | Read raw hydrogen and ethanol signals after the measurement delay. Check both CRC bytes. [Replay and setup](../stm32-i2c-sensor-cards.md) |
| Native simulator | micro:bit V2 | All five | Read raw hydrogen and ethanol signals after the measurement delay. Check both CRC bytes with independent corruptions. [Replay and setup](../microbit-v2-i2c-sensor-cards.md) |
| Native simulator | Z80/CP/M latch board | All five | Read raw hydrogen and ethanol signals after the measurement delay. Check both CRC bytes with independent corruptions. [Replay and setup](../z80-i2c-sensor-cards.md) |
| Native simulator | Eater 6502 with W65C22 | CrispBASIC, CrispLogo, Cowgol | Read raw hydrogen and ethanol signals after the measurement delay. Check both CRC bytes with independent corruptions. [Replay and setup](../w65c22-i2c-sensor-cards.md) |
| Native simulator | G-Pascal 65C02 with W65C22 | ACK EM BASIC, ACK Pascal | Read raw hydrogen and ethanol signals after the measurement delay. Check both CRC bytes with independent corruptions. [Replay and setup](../w65c22-i2c-sensor-cards.md) |

All five means ACK EM BASIC, CrispBASIC, CrispLogo, Cowgol, and ACK Pascal. Other board and language combinations await a provider, toolchain, or wired replay.

Physical board measurements are pending.

## Wiring and native builds

- [Wiring and firmware examples](../i2c-sensor-snapshots.md)

[Native C declarations](../../include/crisp/circuit_api.h) · [Board provider ABI](../circuit-peripherals.md#how-the-operation-ids-work)
