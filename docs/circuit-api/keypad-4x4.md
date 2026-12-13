# 4×4 matrix keypad

Read a single key from a passive switch matrix. Scan repeatedly and debounce in your program if you need key-down events.

Connect R0–R3 to D2–D5 and C0–C3 to D6–D9. The columns use input pull-ups. The example holds R2/C1.

[Set up the Circuit library](README.md) · [Platform coverage](../circuit-platforms.md)

## Tested boards and languages

| Execution route | Board profiles | Languages | Scope and evidence |
| --- | --- | --- | --- |
| Hosted Circuit | Arduino Uno R3, Arduino Nano (classic), Arduino Mega, Raspberry Pi Pico (RP2040), STM32F030F4, STC89C52RC | All five | One live key and release, plus high-impedance rows between scans. [Replay and setup](../gpio-peripheral-batch.md) |
| Native simulator | Arduino Uno R3, Arduino Nano (classic) | All five | Compiled 16 MHz ATmega328P firmware. Verified input order, LED current, live keypad and temperature variation, and unchanged gallery defaults. [Replay and setup](../atmega328p-gpio-peripherals.md) |
| Native simulator | Raspberry Pi Pico (RP2040) | All five | Compiled RP2040 UF2. Wired 3.3 V fixture, live inputs, shift and ADC line fault cases. [Replay and setup](../pico-gpio-peripherals.md) |
| Native simulator | STM32F030F4, STM32G030C6 | All five | Compiled Cortex-M firmware. Separate wired 3.3 V shift/ADC and keypad fixtures, live input and simulator fault checks. [Replay and setup](../stm32-gpio-peripherals.md) |

All five means ACK EM BASIC, CrispBASIC, CrispLogo, Cowgol, and ACK Pascal. Other board and language combinations await a provider, toolchain, or wired replay.

Physical board measurements are pending.

## Quick start

Choose your language. A negative return is an error. Read functions return the reading directly.

<details>
<summary>ACK EM BASIC</summary>

```basic
10 FIRSTROW%=2: FIRSTCOLUMN%=6
20 CALL clbkeypad4scan(FIRSTROW%, FIRSTCOLUMN%, RESULT%)
30 IF RESULT% < 0 THEN 9000
40 PRINT RESULT%
50 END
9000 PRINT RESULT%
9010 END
```

</details>

<details>
<summary>CrispBASIC</summary>

```basic
REM USE CRISPLIB keypad-4x4
result% = FNCircuitKeypad4Scan(2, 6)
IF result% < 0 THEN ERROR 100, "Circuit call failed"
PRINT result%
END
```

</details>

<details>
<summary>CrispLogo</summary>

```logo
to demo
  make "result (clkeypad4scan 2 6)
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
result := ClKeypad4Scan(2, 6);
if result < 0 then ExitWithError(); end if;
print_i16(result as uint16); print_nl();
```

</details>

<details>
<summary>ACK Pascal</summary>

```pascal
program demo(output);
var result: integer;
function ClKeypad4Scan(firstrow, firstcolumn: integer): integer; extern;
begin
  result := ClKeypad4Scan(2, 6);
  if result < 0 then halt;
  writeln(result:1)
end.
```

</details>

## Functions

### Keypad4Scan(first_row, first_column)

Return 0 for no key or 1–16 in row-major order. Return −2 when the scan detects multiple closed positions. Rows return to high impedance after the scan.

- `first_row` — First of four consecutive GPIO pins wired to R0–R3.
- `first_column` — First of four consecutive GPIO pins wired to C0–C3. This range must be separate from the rows.

<details>
<summary>See calls in each language</summary>

| Language | Example call | Result |
| --- | --- | --- |
| ACK EM BASIC | `CALL clbkeypad4scan(FIRSTROW%, FIRSTCOLUMN%, RESULT%)` | `RESULT%` |
| CrispBASIC | `result% = FNCircuitKeypad4Scan(firstrow%, firstcolumn%)` | `result%` |
| CrispLogo | `make "result (clkeypad4scan :first_row :first_column)` | `:result` |
| Cowgol | `result := ClKeypad4Scan(first_row, first_column);` | `result: int16` |
| ACK Pascal | `result := ClKeypad4Scan(first_row, first_column);` | `result: integer` |

</details>

## Wiring and replay

- [Fixture wiring and replay](../gpio-peripheral-batch.md)

## Library source

- [Shared C implementation](../../include/crisp/circuit_gadgets.h)
- [CrispBASIC implementation](../../bindings/basic/gpio-peripherals.bas)

[Native C declarations](../../include/crisp/circuit_api.h) · [Board provider ABI](../circuit-peripherals.md#how-the-operation-ids-work)
