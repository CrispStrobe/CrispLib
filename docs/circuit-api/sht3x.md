# SHT30, SHT31 and SHT35 humidity and temperature

Request a high-repeatability measurement, wait 15 ms, and verify both result checksums.

## How it works

The sensor captures temperature and relative humidity together. Each result word carries a CRC, so a failed bus transfer or checksum invalidates both readings.

## How to use it

Use 0x44 with ADDR low or 0x45 with ADDR high. Power and pull up the bus at a voltage compatible with the module and controller.

Take a sample and read both values from it. Divide each by 100 for degrees Celsius and percent relative humidity.

[Set up the Circuit library](README.md) · [Platform coverage](../circuit-platforms.md)

## Quick start

Choose your language. Signed readings can be negative. Check the return convention for each function.

<details>
<summary>ACK EM BASIC</summary>

```basic
10 SCL%=19: SDA%=18: ADDRESS%=68
20 CALL clbsht3xsample(SCL%, SDA%, ADDRESS%, RESULT%)
30 IF RESULT% < 0 THEN 9000
40 CALL clbsht3xcentidegrees(RESULT%)
50 IF RESULT% = -32768 THEN 9000
60 PRINT RESULT%
70 CALL clbsht3xhundredthsrh(RESULT%)
80 IF RESULT% < 0 THEN 9000
90 PRINT RESULT%
100 END
9000 PRINT RESULT%
9010 END
```

</details>

<details>
<summary>CrispBASIC</summary>

```basic
REM USE CRISPLIB sht3x
scl% = 19
sda% = 18
address% = 68
result% = FNCircuitSht3xSample(scl%, sda%, address%)
IF result% < 0 THEN ERROR 100, "Circuit call failed"
result% = FNCircuitSht3xCentidegrees
IF result% = -32768 THEN ERROR 100, "Circuit call failed"
PRINT result%
result% = FNCircuitSht3xHundredthsRH
IF result% < 0 THEN ERROR 100, "Circuit call failed"
PRINT result%
END
```

</details>

<details>
<summary>CrispLogo</summary>

```logo
to demo
  ; scl = 19, sda = 18, address = 68
  make "result (clsht3xsample 19 18 68)
  if :result < 0 [print :result stop]
  make "result (clsht3xcentidegrees)
  if :result < -32767 [print :result stop]
  print :result
  make "result (clsht3xhundredthsrh)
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
# scl = 19, sda = 18, address = 68
result := ClSht3xSample(19, 18, 68);
if result < 0 then ExitWithError(); end if;
result := ClSht3xCentidegrees();
if result == -32768 then ExitWithError(); end if;
if result < 0 then print("-"); result := -result; end if;
print_i16(result as uint16); print_nl();
result := ClSht3xHundredthsRH();
if result < 0 then ExitWithError(); end if;
print_i16(result as uint16); print_nl();
```

</details>

<details>
<summary>ACK Pascal</summary>

```pascal
program demo(output);
var result: integer;
function ClSht3xSample(scl, sda, address: integer): integer; extern;
function ClSht3xCentidegrees: integer; extern;
function ClSht3xHundredthsRH: integer; extern;
begin
  { scl = 19, sda = 18, address = 68 }
  result := ClSht3xSample(19, 18, 68);
  if result < 0 then halt;
  result := ClSht3xCentidegrees;
  if result = -32768 then halt;
  writeln(result:1);
  result := ClSht3xHundredthsRH;
  if result < 0 then halt;
  writeln(result:1);
end.
```

</details>

## Functions

### Sht3xSample(scl, sda, address)

Capture temperature and humidity. Returns 0, −9 for a bad CRC, or another negative error.

- `scl` — Circuit pin number for the I²C clock.
- `sda` — Circuit pin number for I²C data.
- `address` — Unshifted 7-bit I²C address.

<details>
<summary>See calls in each language</summary>

| Language | Example call | Result |
| --- | --- | --- |
| ACK EM BASIC | `CALL clbsht3xsample(SCL%, SDA%, ADDRESS%, RESULT%)` | `RESULT%` |
| CrispBASIC | `result% = FNCircuitSht3xSample(scl%, sda%, address%)` | `result%` |
| CrispLogo | `make "result (clsht3xsample :scl :sda :address)` | `:result` |
| Cowgol | `result := ClSht3xSample(scl, sda, address);` | `result: int16` |
| ACK Pascal | `result := ClSht3xSample(scl, sda, address);` | `result: integer` |

</details>

### Sht3xCentidegrees()

Read signed hundredths of °C, or −32768 without a valid sample.

<details>
<summary>See calls in each language</summary>

| Language | Example call | Result |
| --- | --- | --- |
| ACK EM BASIC | `CALL clbsht3xcentidegrees(RESULT%)` | `RESULT%` |
| CrispBASIC | `result% = FNCircuitSht3xCentidegrees` | `result%` |
| CrispLogo | `make "result (clsht3xcentidegrees)` | `:result` |
| Cowgol | `result := ClSht3xCentidegrees();` | `result: int16` |
| ACK Pascal | `result := ClSht3xCentidegrees;` | `result: integer` |

</details>

### Sht3xHundredthsRH()

Read relative humidity in hundredths of %RH from 0 to 10000, or −1 without a valid sample.

<details>
<summary>See calls in each language</summary>

| Language | Example call | Result |
| --- | --- | --- |
| ACK EM BASIC | `CALL clbsht3xhundredthsrh(RESULT%)` | `RESULT%` |
| CrispBASIC | `result% = FNCircuitSht3xHundredthsRH` | `result%` |
| CrispLogo | `make "result (clsht3xhundredthsrh)` | `:result` |
| Cowgol | `result := ClSht3xHundredthsRH();` | `result: int16` |
| ACK Pascal | `result := ClSht3xHundredthsRH;` | `result: integer` |

</details>

## Tested boards and languages

| Execution route | Board profiles | Languages | Scope and evidence |
| --- | --- | --- | --- |
| Hosted Circuit | Arduino Uno R3, Arduino Nano (classic), Arduino Mega, Raspberry Pi Pico (RP2040), ESP8266, micro:bit breakout, STM32F030F4, STM32G030C6, ATtiny88, STC89C52RC | All five | 250 wire-level runs and 25 authored Uno gallery programs. See the report for the measured results. [Replay and setup](../../reports/extended-i2c-circuit-qualification.md) |
| Native simulator | Arduino Uno R3, Arduino Nano (classic) | All five | Native ATmega328P firmware with the fast I²C settle fix. Checked two cold boots and held SCL and SDA for each combination. [Replay and setup](../../reports/atmega328p-extended-i2c-qualification.md) |
| Native simulator | Raspberry Pi Pico (RP2040), Raspberry Pi Pico 2 (RP2350) | All five | Wired native UF2 on Pico and ARM ELF on Pico 2 with cold boots, bus frame checks, and held SCL and SDA. [Replay and setup](../../reports/pico-extended-i2c-qualification.md) |
| Native simulator | STM32F030F4, STM32G030C6 | All five | Native STM32 binaries with open-drain PA0 and PA1, verified using cold boots, I²C frames, and held SCL and SDA. [Replay and setup](../../reports/stm32-extended-i2c-qualification.md) |
| Native simulator | micro:bit V2 breakout | All five | Native nRF52833 Intel HEX with open-drain P0 and P1, verified using cold boots, I²C frames, and held SCL and SDA. [Replay and setup](../../reports/microbit-extended-i2c-qualification.md) |

All five means ACK EM BASIC, CrispBASIC, CrispLogo, Cowgol, and ACK Pascal. Other board and language combinations await a provider, toolchain, or wired replay.

Physical board measurements are pending.

## Wiring and native builds

- [Wiring and firmware examples](../i2c-device-drivers.md)

[Native C declarations](../../include/crisp/circuit_api.h) · [Board provider ABI](../circuit-peripherals.md#how-the-operation-ids-work)
