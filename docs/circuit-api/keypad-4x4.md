# 4×4 matrix keypad

Read a single key from a passive switch matrix. Scan repeatedly and debounce in your program if you need key-down events.

## How it works

Each key closes a switch between one row and one column. The scan drives rows in turn and reads the columns to find their intersection.

## How to use it

Connect R0–R3 to D2–D5 and C0–C3 to D6–D9. The columns use input pull-ups. The example holds R2/C1.

Assign all eight wires, scan once with no key held, then press one key and scan again. Use the return map below to translate its position into the legend printed on your keypad.

[Set up the Circuit library](README.md) · [Platform coverage](../circuit-platforms.md)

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
firstrow% = 2
firstcolumn% = 6
result% = FNCircuitKeypad4Scan(firstrow%, firstcolumn%)
IF result% < 0 THEN ERROR 100, "Circuit call failed"
PRINT result%
END
```

</details>

<details>
<summary>CrispLogo</summary>

```logo
to demo
  ; first row = 2, first column = 6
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
# first row = 2, first column = 6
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
  { first row = 2, first column = 6 }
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

### Keypad4SetRows(r0, r1, r2, r3)

Save the four logical row GPIOs in order. Return 0 on success or −1 for an invalid or repeated pin. The previous row assignment remains in effect after a rejected call. No GPIO is driven by this call. Available in native micro:bit V2 firmware.

- `r0` — Logical GPIO wired to keypad R0.
- `r1` — Logical GPIO wired to keypad R1.
- `r2` — Logical GPIO wired to keypad R2.
- `r3` — Logical GPIO wired to keypad R3.

<details>
<summary>See calls in each language</summary>

| Language | Example call | Result |
| --- | --- | --- |
| ACK EM BASIC | `CALL clbkeypad4setrows(R0%, R1%, R2%, R3%, RESULT%)` | `RESULT%` |
| CrispBASIC (native) | `result% = FNCircuitKeypad4SetRows(r0%, r1%, r2%, r3%)` | `result%` |
| CrispLogo | `make "result (clkeypad4setrows :r0 :r1 :r2 :r3)` | `:result` |
| Cowgol | `result := ClKeypad4SetRows(r0, r1, r2, r3);` | `result: int16` |
| ACK Pascal | `result := ClKeypad4SetRows(r0, r1, r2, r3);` | `result: integer` |

</details>

### Keypad4ScanColumns(c0, c1, c2, c3)

Scan the configured rows with the four logical column GPIOs. Return 0 for no key, 1–16 in row-major order, −1 if rows are unset or the pin assignment is invalid, and −2 for multiple closed positions. All rows return to high impedance after the scan. Available in native micro:bit V2 firmware.

- `c0` — Logical GPIO wired to keypad C0.
- `c1` — Logical GPIO wired to keypad C1.
- `c2` — Logical GPIO wired to keypad C2.
- `c3` — Logical GPIO wired to keypad C3.

<details>
<summary>See calls in each language</summary>

| Language | Example call | Result |
| --- | --- | --- |
| ACK EM BASIC | `CALL clbkeypad4scancolumns(C0%, C1%, C2%, C3%, RESULT%)` | `RESULT%` |
| CrispBASIC (native) | `result% = FNCircuitKeypad4ScanColumns(c0%, c1%, c2%, c3%)` | `result%` |
| CrispLogo | `make "result (clkeypad4scancolumns :c0 :c1 :c2 :c3)` | `:result` |
| Cowgol | `result := ClKeypad4ScanColumns(c0, c1, c2, c3);` | `result: int16` |
| ACK Pascal | `result := ClKeypad4ScanColumns(c0, c1, c2, c3);` | `result: integer` |

</details>

## Tested boards and languages

| Execution route | Board profiles | Languages | Scope and evidence |
| --- | --- | --- | --- |
| Hosted Circuit | Arduino Uno R3, Arduino Nano (classic), Arduino Mega, Raspberry Pi Pico (RP2040), STM32F030F4, STC89C52RC | All five | One live key and release, plus high-impedance rows between scans. [Replay and setup](../gpio-peripheral-batch.md) |
| Native simulator | Arduino Uno R3, Arduino Nano (classic) | All five | Compiled 16 MHz ATmega328P firmware. Verified input order, LED current, live keypad and temperature variation, and unchanged gallery defaults. [Replay and setup](../atmega328p-gpio-peripherals.md) |
| Native simulator | Raspberry Pi Pico (RP2040) | All five | Compiled RP2040 UF2. Wired 3.3 V fixture, live inputs, shift and ADC line fault cases. [Replay and setup](../pico-gpio-peripherals.md) |
| Native simulator | STM32F030F4, STM32G030C6 | All five | Compiled Cortex-M firmware. Separate wired 3.3 V shift/ADC and keypad fixtures, live input and simulator fault checks. [Replay and setup](../stm32-gpio-peripherals.md) |
| Native simulator | micro:bit V2 breakout | All five | Compiled nRF52833 firmware. Separate wired 3.3 V shift/ADC and nonconsecutive keypad fixtures, live input and simulator fault checks. [Replay and setup](../microbit-v2-gpio-peripherals.md) |
| Native simulator | STC89C52RC | All five | Native 8051 firmware in three 8 KiB fixtures. Port 1 quasi-bidirectional keypad and 5 V MCP3008 reference. [Replay and setup](../stc89-gpio-peripherals.md) |
| Native simulator | Z80/CP/M with port latch | All five | Native COM programs with extracted ports, a 5 V MCP3008 reference, and low-side keypad row switches. [Replay and setup](../z80-gpio-peripherals.md) |
| Native simulator | 65C02 with W65C22 | All five | Native 32 KiB ROMs on the Eater and G-Pascal console profiles, with a 5 V MCP3008 reference and VIA keypad rows released as inputs. [Replay and setup](../w65c22-gpio-peripherals.md) |
| Native simulator | Raspberry Pi Pico 2 (RP2350) | All five | Scan the held key, observe its release, and check that all rows are released. [Replay and setup](../pico-gpio-peripherals.md) |
| Native simulator | Raspberry Pi Pico (RP2040), Raspberry Pi Pico 2 (RP2350) | All five | The held 9 key returns code 10. Releasing it returns zero on the next scan. The library releases each row after reading it. [Replay and setup](../pico-gpio-device-cards.md) |
| Native simulator | Arduino Uno R3, Arduino Nano (classic) | All five | The held 9 key returns code 10. Releasing it returns zero on the next scan. The library releases each row after reading it. [Replay and setup](../avr-gpio-device-cards.md) |

All five means ACK EM BASIC, CrispBASIC, CrispLogo, Cowgol, and ACK Pascal. Other board and language combinations await a provider, toolchain, or wired replay.

Physical board measurements are pending.

## Wiring and replay

- [Fixture wiring and replay](../gpio-peripheral-batch.md)

## Library source

- [Shared C implementation](../../include/crisp/circuit_gadgets.h)
- [CrispBASIC implementation](../../bindings/basic/gpio-peripherals.bas)

[Native C declarations](../../include/crisp/circuit_api.h) · [Board provider ABI](../circuit-peripherals.md#how-the-operation-ids-work)
