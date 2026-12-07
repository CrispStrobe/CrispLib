# SGP30 raw gas signals

The read sends the raw-signal command, waits 25 ms, and validates both CRC bytes before returning hydrogen and ethanol signals. Packed pins are SCL × 128 + SDA.

## Function reference

| Function | Operation ID | Arguments | Definition and return value |
| --- | ---: | --- | --- |
| Capture sensor sample | `37` | `packed pins, address, kind, 0` | Acquire the sample and replace the cache. Returns 0 on success. C is `crisp_sensor_read(bus, kind, address, sample)`, which fills the caller-owned sample. |
| Read cached low byte | `38` | `field, byte=0, 0, 0` | Return the low octet of a cached field. Field order from zero is hydrogen, ethanol. C is `crisp_sensor_byte(sample, field, byte)`. |
| Read cached high byte | `38` | `field, byte=1, 0, 0` | Return the high octet. For unsigned words in a wide integer, combine as low + 256 × high. See the snapshot guide for signed fields and units. |

[Native C declarations](../../include/crisp/i2c_sensors.h) · [Operation ID and language calling conventions](../circuit-peripherals.md#how-the-operation-ids-work)

## Examples by language

Initialize the provider and use the pin numbers for your board. Where a
snippet uses Uno I²C wiring, 19 and 18 mean A5 and A4. Change these if
your board guide uses a different pin pair. Check each returned status
before continuing. CrispBASIC dispatcher examples use the Circuit-enabled
compact native profile.

<details>
<summary>ACK EM BASIC</summary>

```basic
10 REM Capture sensor sample
20 OP%=37: A%=2450: B%=88: C%=5: D%=0
30 CALL clbcircuit(OP%,A%,B%,C%,D%,RESULT%)

40 REM Read cached low byte
50 OP%=38: A%=0: B%=0: C%=0: D%=0
60 CALL clbcircuit(OP%,A%,B%,C%,D%,RESULT%)

70 REM Read cached high byte
80 OP%=38: A%=0: B%=1: C%=0: D%=0
90 CALL clbcircuit(OP%,A%,B%,C%,D%,RESULT%)
100 END
```

</details>

<details>
<summary>CrispBASIC</summary>

```basic
REM Capture sensor sample
result% = FNclcircuit(37, 2450, 88, 5, 0)

REM Read cached low byte
result% = FNclcircuit(38, 0, 0, 0, 0)

REM Read cached high byte
result% = FNclcircuit(38, 0, 1, 0, 0)
```

</details>

<details>
<summary>CrispLogo</summary>

```logo
; Capture sensor sample
make "result (clcircuit 37 2450 88 5 0)

; Read cached low byte
make "result (clcircuit 38 0 0 0 0)

; Read cached high byte
make "result (clcircuit 38 0 1 0 0)
```

</details>

<details>
<summary>Cowgol</summary>

```cowgol
include "circuit.coh";
var result: int16;

# Capture sensor sample
result := ClCircuit(37, 2450, 88, 5, 0);

# Read cached low byte
result := ClCircuit(38, 0, 0, 0, 0);

# Read cached high byte
result := ClCircuit(38, 0, 1, 0, 0);
```

</details>

<details>
<summary>ACK Pascal</summary>

```pascal
{ In the declaration section }
function clcircuit(service, a, b, c, d: integer): integer; extern;

{ In the program body, with result declared as integer }
{ Capture sensor sample }
result := clcircuit(37, 2450, 88, 5, 0);

{ Read cached low byte }
result := clcircuit(38, 0, 0, 0, 0);

{ Read cached high byte }
result := clcircuit(38, 0, 1, 0, 0);
```

</details>

## Wiring, native builds, and complete programs

- [Sensor settings, units, wiring, and runnable programs](../i2c-sensor-snapshots.md)
