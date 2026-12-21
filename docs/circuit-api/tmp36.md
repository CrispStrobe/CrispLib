# TMP36 analog temperature sensor

Read the sensor on an MCP3008 channel. Subtract 500 from the result in millivolts to obtain tenths of a degree Celsius. For example, 750 mV corresponds to 25.0 °C and 400 mV corresponds to −10.0 °C.

## How it works

The sensor output rises by 10 mV per °C and is 500 mV at 0 °C. The library converts the ADC code using the reference voltage you supply.

## How to use it

Connect TMP36 OUT to CH0 and share ground with the ADC. Connect the ADC as in the MCP3008 guide and pass its measured VREF in millivolts. The example uses D13/D11/D10/D12 for SPI and a 5 V reference.

Connect VOUT to the selected MCP3008 channel and pass the actual ADC reference in millivolts. A result of 750 mV corresponds to 25.0 °C. A result of 400 mV corresponds to −10.0 °C.

[Set up the Circuit library](README.md) · [Platform coverage](../circuit-platforms.md)

## Quick start

Choose your language. Signed readings can be negative. Check the return convention for each function.

The signed measurement functions document −32768 as the error result. Treat other negative results from those functions as valid measurements.

<details>
<summary>ACK EM BASIC</summary>

```basic
10 CLK%=13: MOSI%=11: CS%=10: MISO%=12
20 CALL clbadcselect(CLK%, MOSI%, CS%, MISO%, RESULT%)
30 IF RESULT% < 0 THEN 9000
40 CHANNEL%=0: REFERENCEMV%=5000
50 CALL clbtmp36millivolts(CHANNEL%, REFERENCEMV%, RESULT%)
60 IF RESULT% < 0 THEN 9000
70 PRINT RESULT%
80 END
9000 PRINT RESULT%
9010 END
```

</details>

<details>
<summary>CrispBASIC</summary>

```basic
REM USE CRISPLIB mcp3008, tmp36
clk% = 13
mosi% = 11
cs% = 10
miso% = 12
result% = FNCircuitAdcSelect(clk%, mosi%, cs%, miso%)
IF result% < 0 THEN ERROR 100, "Circuit call failed"
channel% = 0
referencemv% = 5000
result% = FNCircuitTmp36Millivolts(channel%, referencemv%)
IF result% < 0 THEN ERROR 100, "Circuit call failed"
PRINT result%
END
```

</details>

<details>
<summary>CrispLogo</summary>

```logo
to demo
  ; clk = 13, mosi = 11, cs = 10, miso = 12
  make "result (cladcselect 13 11 10 12)
  if :result < 0 [print :result stop]
  ; channel = 0, reference mv = 5000
  make "result (cltmp36millivolts 0 5000)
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
# clk = 13, mosi = 11, cs = 10, miso = 12
result := ClAdcSelect(13, 11, 10, 12);
if result < 0 then ExitWithError(); end if;
# channel = 0, reference mv = 5000
result := ClTmp36Millivolts(0, 5000);
if result < 0 then ExitWithError(); end if;
print_i16(result as uint16); print_nl();
```

</details>

<details>
<summary>ACK Pascal</summary>

```pascal
program demo(output);
var result: integer;
function ClAdcSelect(clk, mosi, cs, miso: integer): integer; extern;
function ClTmp36Millivolts(channel, referencemv: integer): integer; extern;
begin
  { clk = 13, mosi = 11, cs = 10, miso = 12 }
  result := ClAdcSelect(13, 11, 10, 12);
  if result < 0 then halt;
  { channel = 0, reference mv = 5000 }
  result := ClTmp36Millivolts(0, 5000);
  if result < 0 then halt;
  writeln(result:1)
end.
```

</details>

## Functions

### Tmp36Millivolts(channel, reference_mv)

Return the sensor voltage in millivolts, rounded to the nearest millivolt. Call AdcSelect first. The ADC still limits measurement resolution.

- `channel` — ADC channel or differential-pair selector, 0–7.
- `reference_mv` — Measured converter reference in millivolts, 1–5500.

<details>
<summary>See calls in each language</summary>

| Language | Example call | Result |
| --- | --- | --- |
| ACK EM BASIC | `CALL clbtmp36millivolts(CHANNEL%, REFERENCEMV%, RESULT%)` | `RESULT%` |
| CrispBASIC | `result% = FNCircuitTmp36Millivolts(channel%, referencemv%)` | `result%` |
| CrispLogo | `make "result (cltmp36millivolts :channel :reference_mv)` | `:result` |
| Cowgol | `result := ClTmp36Millivolts(channel, reference_mv);` | `result: int16` |
| ACK Pascal | `result := ClTmp36Millivolts(channel, reference_mv);` | `result: integer` |

</details>

### Tmp36Temperature(channel, reference_mv)

Read the TMP36 through the selected MCP3008. Return signed tenths of a degree Celsius or −32768 on error.

- `channel` — ADC channel or differential-pair selector, 0–7.
- `reference_mv` — Measured converter reference in millivolts, 1–5500.

<details>
<summary>See calls in each language</summary>

| Language | Example call | Result |
| --- | --- | --- |
| ACK EM BASIC | `CALL clbtmp36temperature(CHANNEL%, REFERENCEMV%, RESULT%)` | `RESULT%` |
| CrispBASIC | `result% = FNCircuitTmp36Temperature(channel%, referencemv%)` | `result%` |
| CrispLogo | `make "result (cltmp36temperature :channel :reference_mv)` | `:result` |
| Cowgol | `result := ClTmp36Temperature(channel, reference_mv);` | `result: int16` |
| ACK Pascal | `result := ClTmp36Temperature(channel, reference_mv);` | `result: integer` |

</details>

### Tmp36FromMillivolts(measured_mv)

Convert a measured output voltage to signed tenths of a degree Celsius. Accepts 0–5500 mV and returns −32768 for invalid input.

- `measured_mv` — Measured TMP36 output in millivolts, 0–5500.

<details>
<summary>See calls in each language</summary>

| Language | Example call | Result |
| --- | --- | --- |
| ACK EM BASIC | `CALL clbtmp36frommillivolts(MEASUREDMV%, RESULT%)` | `RESULT%` |
| CrispBASIC | `result% = FNCircuitTmp36FromMillivolts(measuredmv%)` | `result%` |
| CrispLogo | `make "result (cltmp36frommillivolts :measured_mv)` | `:result` |
| Cowgol | `result := ClTmp36FromMillivolts(measured_mv);` | `result: int16` |
| ACK Pascal | `result := ClTmp36FromMillivolts(measured_mv);` | `result: integer` |

</details>

## Tested boards and languages

| Execution route | Board profiles | Languages | Scope and evidence |
| --- | --- | --- | --- |
| Hosted Circuit | Arduino Uno R3, Arduino Nano (classic), Arduino Mega, Raspberry Pi Pico (RP2040), STM32F030F4, STC89C52RC, micro:bit breakout, ESP8266 | All five | Named APIs with measured output patterns, shifted input, segment currents, or ADC conversion. [Replay and setup](../gpio-peripheral-batch.md) |
| Native simulator | Arduino Uno R3, Arduino Nano (classic) | All five | Compiled 16 MHz ATmega328P firmware. Verified input order, LED current, live keypad and temperature variation, and unchanged gallery defaults. [Replay and setup](../atmega328p-gpio-peripherals.md) |
| Native simulator | Raspberry Pi Pico (RP2040) | All five | Compiled RP2040 UF2. Wired 3.3 V fixture, live inputs, shift and ADC line fault cases. [Replay and setup](../pico-gpio-peripherals.md) |
| Native simulator | STM32F030F4, STM32G030C6 | All five | Compiled Cortex-M firmware. Separate wired 3.3 V shift/ADC and keypad fixtures, live input and simulator fault checks. [Replay and setup](../stm32-gpio-peripherals.md) |
| Native simulator | micro:bit V2 breakout | All five | Compiled nRF52833 firmware. Separate wired 3.3 V shift/ADC and nonconsecutive keypad fixtures, live input and simulator fault checks. [Replay and setup](../microbit-v2-gpio-peripherals.md) |
| Native simulator | STC89C52RC | All five | Native 8051 firmware in three 8 KiB fixtures. Port 1 quasi-bidirectional keypad and 5 V MCP3008 reference. [Replay and setup](../stc89-gpio-peripherals.md) |
| Native simulator | Z80/CP/M with port latch | All five | Native COM programs with extracted ports, a 5 V MCP3008 reference, and low-side keypad row switches. [Replay and setup](../z80-gpio-peripherals.md) |
| Native simulator | 65C02 with W65C22 | All five | Native 32 KiB ROMs on the Eater and G-Pascal console profiles, with a 5 V MCP3008 reference and VIA keypad rows released as inputs. [Replay and setup](../w65c22-gpio-peripherals.md) |
| Native simulator | Raspberry Pi Pico 2 (RP2350) | All five | Read two simulated temperatures through MCP3008 and detect grounded MISO. [Replay and setup](../pico-gpio-peripherals.md) |
| Native simulator | Raspberry Pi Pico (RP2040), Raspberry Pi Pico 2 (RP2350) | All five | MCP3008 CH0 reads 0.75 V at 25 °C and 0.40 V at −10 °C. Both the ADC and its reference use 3.3 V. [Replay and setup](../pico-gpio-device-cards.md) |
| Native simulator | Arduino Uno R3, Arduino Nano (classic) | All five | The MCP3008 returns codes 153 at 25 °C and 82 at −10 °C. With the 5 V reference the library reports 747 mV and 400 mV. [Replay and setup](../avr-gpio-device-cards.md) |
| Native simulator | STM32F030F4, STM32G030C6, micro:bit V2 breakout | All five | MCP3008 CH0 reads 0.75 V at 25 °C and 0.40 V at −10 °C with a 3.3 V reference. [Replay and setup](../stm32-microbit-gpio-device-cards.md) |
| Native simulator | STC89C52RC, Z80/CP/M with port latch | All five | MCP3008 CH0 reads 0.75 V at 25 °C and 0.40 V at −10 °C with a 5 V reference. [Replay and setup](../retro-gpio-device-cards.md) |
| Native simulator | Eater 65C02 with W65C22 | CrispBASIC, CrispLogo, Cowgol | MCP3008 CH0 reads 0.75 V at 25 °C and 0.40 V at −10 °C with a 5 V reference. [Replay and setup](../retro-gpio-device-cards.md) |
| Native simulator | G-Pascal 65C02 with W65C22 | ACK EM BASIC, ACK Pascal | MCP3008 CH0 reads 0.75 V at 25 °C and 0.40 V at −10 °C with a 5 V reference. [Replay and setup](../retro-gpio-device-cards.md) |
| Native simulator | STC89C52RC | All five | Shared shift and ADC clock. Checks display latch, shift input, live TMP36 output, wrong input strap and grounded ADC DOUT. [Replay and setup](../stc89-gpio-peripherals.md#combined-digital-and-analog-workbench) |

All five means ACK EM BASIC, CrispBASIC, CrispLogo, Cowgol, and ACK Pascal. Other board and language combinations await a provider, toolchain, or wired replay.

Physical board measurements are pending.

## Wiring and replay

- [Fixture wiring and replay](../gpio-peripheral-batch.md)

## Library source

- [Shared C implementation](../../include/crisp/circuit_gadgets.h)
- [CrispBASIC implementation](../../tools/circuit-api-basic.py)

[Native C declarations](../../include/crisp/circuit_api.h) · [Board provider ABI](../circuit-peripherals.md#how-the-operation-ids-work)
