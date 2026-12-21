# ADXL345 accelerometer

Enable 100 Hz measurement in full-resolution ±16 g mode. Sample all three axes together.

## How it works

The chip measures acceleration along three axes. At rest, the vertical axis usually measures about 1 g, and the other axes read near zero.

## How to use it

For I²C, hold CS high. ALT ADDRESS low selects 0x53 and high selects 0x1D.

Start the accelerometer, wait for a sample, then read all three axes. Tilt the sensor and sample again. Multiply each count by about 0.0039 for acceleration in g.

[Set up the Circuit library](README.md) · [Platform coverage](../circuit-platforms.md)

## Quick start

Choose your language. A negative return is an error. Read functions return the reading directly.

<details>
<summary>ACK EM BASIC</summary>

```basic
10 SCL%=19: SDA%=18: ADDRESS%=83
20 CALL clbadxl345begin(SCL%, SDA%, ADDRESS%, RESULT%)
30 IF RESULT% < 0 THEN 9000
40 MILLISECONDS%=10
50 CALL clbdelayms(MILLISECONDS%, RESULT%)
60 IF RESULT% < 0 THEN 9000
70 SCL%=19: SDA%=18: ADDRESS%=83
80 CALL clbadxl345sample(SCL%, SDA%, ADDRESS%, RESULT%)
90 IF RESULT% < 0 THEN 9000
100 AXIS%=0
110 CALL clbadxl345axis(AXIS%, RESULT%)
120 IF RESULT% < 0 THEN 9000
130 AXIS%=1
140 CALL clbadxl345axis(AXIS%, RESULT%)
150 IF RESULT% < 0 THEN 9000
160 AXIS%=2
170 CALL clbadxl345axis(AXIS%, RESULT%)
180 IF RESULT% < 0 THEN 9000
190 PRINT RESULT%
200 END
9000 PRINT RESULT%
9010 END
```

</details>

<details>
<summary>CrispBASIC</summary>

```basic
REM USE CRISPLIB gpio, adxl345
scl% = 19
sda% = 18
address% = 83
result% = FNCircuitAdxl345Begin(scl%, sda%, address%)
IF result% < 0 THEN ERROR 100, "Circuit call failed"
milliseconds% = 10
result% = FNCircuitDelayMs(milliseconds%)
IF result% < 0 THEN ERROR 100, "Circuit call failed"
result% = FNCircuitAdxl345Sample(scl%, sda%, address%)
IF result% < 0 THEN ERROR 100, "Circuit call failed"
axis% = 0
result% = FNCircuitAdxl345Axis(axis%)
IF result% < 0 THEN ERROR 100, "Circuit call failed"
axis% = 1
result% = FNCircuitAdxl345Axis(axis%)
IF result% < 0 THEN ERROR 100, "Circuit call failed"
axis% = 2
result% = FNCircuitAdxl345Axis(axis%)
IF result% < 0 THEN ERROR 100, "Circuit call failed"
PRINT result%
END
```

</details>

<details>
<summary>CrispLogo</summary>

```logo
to demo
  ; scl = 19, sda = 18, address = 83
  make "result (cladxl345begin 19 18 83)
  if :result < 0 [print :result stop]
  ; milliseconds = 10
  make "result (cldelayms 10)
  if :result < 0 [print :result stop]
  ; scl = 19, sda = 18, address = 83
  make "result (cladxl345sample 19 18 83)
  if :result < 0 [print :result stop]
  ; axis = 0
  make "result (cladxl345axis 0)
  if :result < 0 [print :result stop]
  ; axis = 1
  make "result (cladxl345axis 1)
  if :result < 0 [print :result stop]
  ; axis = 2
  make "result (cladxl345axis 2)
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
# scl = 19, sda = 18, address = 83
result := ClAdxl345Begin(19, 18, 83);
if result < 0 then ExitWithError(); end if;
# milliseconds = 10
result := ClDelayMs(10);
if result < 0 then ExitWithError(); end if;
# scl = 19, sda = 18, address = 83
result := ClAdxl345Sample(19, 18, 83);
if result < 0 then ExitWithError(); end if;
# axis = 0
result := ClAdxl345Axis(0);
if result < 0 then ExitWithError(); end if;
# axis = 1
result := ClAdxl345Axis(1);
if result < 0 then ExitWithError(); end if;
# axis = 2
result := ClAdxl345Axis(2);
if result < 0 then ExitWithError(); end if;
if result < 0 then print("-"); result := -result; end if;
print_i16(result as uint16); print_nl();
```

</details>

<details>
<summary>ACK Pascal</summary>

```pascal
program demo(output);
var result: integer;
function ClAdxl345Begin(scl, sda, address: integer): integer; extern;
function ClDelayMs(milliseconds: integer): integer; extern;
function ClAdxl345Sample(scl, sda, address: integer): integer; extern;
function ClAdxl345Axis(axis: integer): integer; extern;
begin
  { scl = 19, sda = 18, address = 83 }
  result := ClAdxl345Begin(19, 18, 83);
  if result < 0 then halt;
  { milliseconds = 10 }
  result := ClDelayMs(10);
  if result < 0 then halt;
  { scl = 19, sda = 18, address = 83 }
  result := ClAdxl345Sample(19, 18, 83);
  if result < 0 then halt;
  { axis = 0 }
  result := ClAdxl345Axis(0);
  if result < 0 then halt;
  { axis = 1 }
  result := ClAdxl345Axis(1);
  if result < 0 then halt;
  { axis = 2 }
  result := ClAdxl345Axis(2);
  if result < 0 then halt;
  writeln(result:1)
end.
```

</details>

## Functions

### Adxl345Begin(scl, sda, address)

Check the device ID and enable the measurement. Returns 0 or a negative status. A wrong chip ID returns −7.

- `scl` — Circuit pin number for the I²C clock.
- `sda` — Circuit pin number for I²C data.
- `address` — Unshifted 7-bit I²C address.

<details>
<summary>See calls in each language</summary>

| Language | Example call | Result |
| --- | --- | --- |
| ACK EM BASIC | `CALL clbadxl345begin(SCL%, SDA%, ADDRESS%, RESULT%)` | `RESULT%` |
| CrispBASIC | `result% = FNCircuitAdxl345Begin(scl%, sda%, address%)` | `result%` |
| CrispLogo | `make "result (cladxl345begin :scl :sda :address)` | `:result` |
| Cowgol | `result := ClAdxl345Begin(scl, sda, address);` | `result: int16` |
| ACK Pascal | `result := ClAdxl345Begin(scl, sda, address);` | `result: integer` |

</details>

### Adxl345Sample(scl, sda, address)

Capture X, Y and Z together. Returns 0 or a negative status.

- `scl` — Circuit pin number for the I²C clock.
- `sda` — Circuit pin number for I²C data.
- `address` — Unshifted 7-bit I²C address.

<details>
<summary>See calls in each language</summary>

| Language | Example call | Result |
| --- | --- | --- |
| ACK EM BASIC | `CALL clbadxl345sample(SCL%, SDA%, ADDRESS%, RESULT%)` | `RESULT%` |
| CrispBASIC | `result% = FNCircuitAdxl345Sample(scl%, sda%, address%)` | `result%` |
| CrispLogo | `make "result (cladxl345sample :scl :sda :address)` | `:result` |
| Cowgol | `result := ClAdxl345Sample(scl, sda, address);` | `result: int16` |
| ACK Pascal | `result := ClAdxl345Sample(scl, sda, address);` | `result: integer` |

</details>

### Adxl345Axis(axis)

Read X (0), Y (1), or Z (2) in signed counts, nominally 3.9 mg per count. Returns −32768 when unavailable.

- `axis` — Axis index. Use 0 for X, 1 for Y, or 2 for Z.

<details>
<summary>See calls in each language</summary>

| Language | Example call | Result |
| --- | --- | --- |
| ACK EM BASIC | `CALL clbadxl345axis(AXIS%, RESULT%)` | `RESULT%` |
| CrispBASIC | `result% = FNCircuitAdxl345Axis(axis%)` | `result%` |
| CrispLogo | `make "result (cladxl345axis :axis)` | `:result` |
| Cowgol | `result := ClAdxl345Axis(axis);` | `result: int16` |
| ACK Pascal | `result := ClAdxl345Axis(axis);` | `result: integer` |

</details>

## Tested boards and languages

Wired Circuit and physical board results are pending for this device.

## Wiring and native builds

- [Wiring and firmware examples](../i2c-device-drivers.md)

[Native C declarations](../../include/crisp/circuit_api.h) · [Board provider ABI](../circuit-peripherals.md#how-the-operation-ids-work)
