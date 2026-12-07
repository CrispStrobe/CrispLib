# SSD1306 and SH1106 monochrome OLED

Both controllers use a 128×64 visible display in these examples. Choose the correct controller at Begin. Drawing updates a local frame until Show sends it.

## SSD1306

Use the SSD1306 page API on small targets, or its buffered setup on STM32.

## SH1106

Choose the RAM column that maps to visible x=0 on the module. The common
centered 128-column panel starts at column 2 in 132-column RAM.

## Function reference

| Function | Operation ID | Arguments | Definition and return value |
| --- | ---: | --- | --- |
| Begin buffered SSD1306 | `43` | `bus, address, controller=0, column=0` | Initialize the SSD1306 and a blank buffer. STM32 uses bus 1 for PA0/PA1. C is `crisp_oled_begin(bus, address)`. Returns 0. |
| Fill | `44` | `ink` | Set all pixels in the RAM frame. Ink 0 is dark and 1 is lit. C is `crisp_oled_fill(ink)`. Returns 0. |
| Draw one character | `45` | `x, y, ink, byte` | Draw one 8×8 glyph with clipping at the right and bottom edges. C exposes whole-string `crisp_oled_text(x, y, text, length, ink)` and NUL-terminated `crisp_oled_print(x, y, text, ink)`. Returns 0. |
| Show | `46` | `none` | Send the frame to the panel. A transfer failure preserves the buffer for retry. C is `crisp_oled_show()`. Returns 0. |
| Begin buffered SH1106 | `43` | `bus, address, controller=1, column` | Initialize the SH1106. Choose the first visible RAM column, 0–4. A centered panel uses 2. C is `crisp_oled_begin_sh1106(bus, address, column)`. Returns 0. |
| Show SH1106 frame | `46` | `none` | The same Show sends the new SH1106 buffer at its configured column offset. |
| Begin SSD1306 page mode | `30` | `scl, sda, address` | Initialize a display on a provider that exposes the low-memory page surface. C is `crisp_ssd1306_init(bus, address)`. Returns 0. |
| Write SSD1306 page byte | `31` | `packed pins, address, packed position, octet` | Pack pins as SCL × 128 + SDA, and position as page × 128 + column. Each octet is a vertical eight-pixel stripe. C can write a span using `crisp_ssd1306_page(bus, address, page, column, data, count)`. Returns 0. |

[Native C declarations](../../include/crisp/ssd1306_canvas.h) · [Operation ID and language calling conventions](../circuit-peripherals.md#how-the-operation-ids-work)

### Named drawing interface

| Function | Arguments | Definition and return value |
| --- | --- | --- |
| `crisp_oled_begin(bus, address)` | Configured bus ID and 7-bit address | Initialize the SSD1306 and a blank buffer. Returns 0 or a negative status. |
| `crisp_oled_begin_sh1106(bus, address, column)` | Bus ID, address, first visible RAM column 0–4 | Initialize the SH1106 and its visible window. Returns 0 or a negative status. |
| `crisp_oled_fill(ink)` | Ink 0 or 1 | Set the local frame dark or lit. Returns 0 or a negative status. |
| `crisp_oled_text(x, y, text, length, ink)` | Visible pixel x 0–127, y 0–63, byte string, byte count, ink 0 or 1 | Draw printable ASCII in 8×8 cells with clipping. Other octets draw a replacement glyph. Returns 0 or a negative status. |
| `crisp_oled_print(x, y, text, ink)` | Visible pixel coordinates, NUL-terminated text, ink | Draw the string into the local frame. Returns 0 or a negative status. |
| `crisp_oled_show()` | None | Transfer the whole visible frame. A failed transfer preserves the buffer for another Show. |

Services 43–47 belong to the STM32 buffered provider. Service 47 with
`1,x,y,ink` routes compact native standard output to the local frame.
Four zeros restore the console. Use the named output routines or the
build's existing `PRINT` when drawing text.

[Circuit OLED declarations](../../include/crisp/ssd1306_circuit.h) ·
[Cowgol binding](../../bindings/cowgol/cgen/ssd1306.coh)

## Examples by language

Initialize the provider and use the pin numbers for your board. Where a
snippet uses Uno I²C wiring, 19 and 18 mean A5 and A4. Change these if
your board guide uses a different pin pair. Check each returned status
before continuing. CrispBASIC dispatcher examples use the Circuit-enabled
compact native profile.

<details>
<summary>ACK EM BASIC</summary>

**Switch only the setup for SH1106**

```basic
10 BUS%=1: ADDRESS%=60: OFFSET%=2
20 CALL clbsh1106begin(BUS%,ADDRESS%,OFFSET%,STATUS%)
```

**Native STM32 whole-string drawing on SSD1306**

```basic
10 BUS%=1: ADDRESS%=60: X%=4: Y%=5: WHITE%=1: BLACK%=0
20 CALL clboledbegin(BUS%,ADDRESS%,STATUS%)
30 CALL clboledfill(BLACK%,STATUS%)
40 MESSAGE$="CRISPLIB"
50 CALL clboledtext(X%,Y%,MESSAGE$,WHITE%,STATUS%)
60 CALL clboledshow(STATUS%)
70 END
```

**STM32 buffered SSD1306**

```basic
10 REM Begin buffered SSD1306
20 OP%=43: A%=1: B%=60: C%=0: D%=0
30 CALL clbcircuit(OP%,A%,B%,C%,D%,RESULT%)

40 REM Fill
50 OP%=44: A%=0: B%=0: C%=0: D%=0
60 CALL clbcircuit(OP%,A%,B%,C%,D%,RESULT%)

70 REM Draw one character
80 OP%=45: A%=4: B%=5: C%=1: D%=67
90 CALL clbcircuit(OP%,A%,B%,C%,D%,RESULT%)

100 REM Show
110 OP%=46: A%=0: B%=0: C%=0: D%=0
120 CALL clbcircuit(OP%,A%,B%,C%,D%,RESULT%)
130 END
```

**STM32 buffered SH1106**

```basic
10 REM Begin buffered SH1106
20 OP%=43: A%=1: B%=60: C%=1: D%=2
30 CALL clbcircuit(OP%,A%,B%,C%,D%,RESULT%)

40 REM Fill
50 OP%=44: A%=0: B%=0: C%=0: D%=0
60 CALL clbcircuit(OP%,A%,B%,C%,D%,RESULT%)

70 REM Draw one character
80 OP%=45: A%=4: B%=5: C%=1: D%=67
90 CALL clbcircuit(OP%,A%,B%,C%,D%,RESULT%)

100 REM Show
110 OP%=46: A%=0: B%=0: C%=0: D%=0
120 CALL clbcircuit(OP%,A%,B%,C%,D%,RESULT%)
130 END
```

**SSD1306 low-memory page mode**

```basic
10 REM Begin SSD1306 page mode
20 OP%=30: A%=19: B%=18: C%=60: D%=0
30 CALL clbcircuit(OP%,A%,B%,C%,D%,RESULT%)

40 REM Write SSD1306 page byte
50 OP%=31: A%=2450: B%=60: C%=1023: D%=165
60 CALL clbcircuit(OP%,A%,B%,C%,D%,RESULT%)
70 END
```

</details>

<details>
<summary>CrispBASIC</summary>

**Switch only the setup for SH1106**

```basic
status% = FNclcircuit(43,1,60,1,2)
```

**Native STM32 whole-string drawing on SSD1306**

```basic
status% = FNclcircuit(43,1,60,0,0)
status% = FNclcircuit(44,0,0,0,0)
status% = FNclcircuit(47,1,4,5,1)
PRINT "CRISPLIB"
status% = FNclcircuit(47,0,0,0,0)
status% = FNclcircuit(46,0,0,0,0)
```

**STM32 buffered SSD1306**

```basic
REM Begin buffered SSD1306
result% = FNclcircuit(43, 1, 60, 0, 0)

REM Fill
result% = FNclcircuit(44, 0, 0, 0, 0)

REM Draw one character
result% = FNclcircuit(45, 4, 5, 1, 67)

REM Show
result% = FNclcircuit(46, 0, 0, 0, 0)
```

**STM32 buffered SH1106**

```basic
REM Begin buffered SH1106
result% = FNclcircuit(43, 1, 60, 1, 2)

REM Fill
result% = FNclcircuit(44, 0, 0, 0, 0)

REM Draw one character
result% = FNclcircuit(45, 4, 5, 1, 67)

REM Show
result% = FNclcircuit(46, 0, 0, 0, 0)
```

**SSD1306 low-memory page mode**

```basic
REM Begin SSD1306 page mode
result% = FNclcircuit(30, 19, 18, 60, 0)

REM Write SSD1306 page byte
result% = FNclcircuit(31, 2450, 60, 1023, 165)
```

</details>

<details>
<summary>CrispLogo</summary>

**Switch only the setup for SH1106**

```logo
; Use the named reporters from the native SH1106 example.
make "status (oled.begin 1 60 2)
```

**Native STM32 whole-string drawing on SSD1306**

```logo
; Use the named reporters from the native SSD1306 example.
make "status (oled.begin 1 60)
make "status (oled.fill 0)
make "status (oled.text 4 5 "CRISPLIB)
make "status (oled.show)
```

**STM32 buffered SSD1306**

```logo
; Begin buffered SSD1306
make "result (clcircuit 43 1 60 0 0)

; Fill
make "result (clcircuit 44 0 0 0 0)

; Draw one character
make "result (clcircuit 45 4 5 1 67)

; Show
make "result (clcircuit 46 0 0 0 0)
```

**STM32 buffered SH1106**

```logo
; Begin buffered SH1106
make "result (clcircuit 43 1 60 1 2)

; Fill
make "result (clcircuit 44 0 0 0 0)

; Draw one character
make "result (clcircuit 45 4 5 1 67)

; Show
make "result (clcircuit 46 0 0 0 0)
```

**SSD1306 low-memory page mode**

```logo
; Begin SSD1306 page mode
make "result (clcircuit 30 19 18 60 0)

; Write SSD1306 page byte
make "result (clcircuit 31 2450 60 1023 165)
```

</details>

<details>
<summary>Cowgol</summary>

**Switch only the setup for SH1106**

```cowgol
var status := Sh1106Begin(1, 60, 2);
```

**Native STM32 whole-string drawing on SSD1306**

```cowgol
include "ssd1306.coh";

var status := OledBegin(1, 60);
status := OledFill(0);
status := OledText(4, 5, "CRISPLIB", 1);
status := OledShow();
```

**STM32 buffered SSD1306**

```cowgol
include "circuit.coh";
var result: int16;

# Begin buffered SSD1306
result := ClCircuit(43, 1, 60, 0, 0);

# Fill
result := ClCircuit(44, 0, 0, 0, 0);

# Draw one character
result := ClCircuit(45, 4, 5, 1, 67);

# Show
result := ClCircuit(46, 0, 0, 0, 0);
```

**STM32 buffered SH1106**

```cowgol
include "circuit.coh";
var result: int16;

# Begin buffered SH1106
result := ClCircuit(43, 1, 60, 1, 2);

# Fill
result := ClCircuit(44, 0, 0, 0, 0);

# Draw one character
result := ClCircuit(45, 4, 5, 1, 67);

# Show
result := ClCircuit(46, 0, 0, 0, 0);
```

**SSD1306 low-memory page mode**

```cowgol
include "circuit.coh";
var result: int16;

# Begin SSD1306 page mode
result := ClCircuit(30, 19, 18, 60, 0);

# Write SSD1306 page byte
result := ClCircuit(31, 2450, 60, 1023, 165);
```

</details>

<details>
<summary>ACK Pascal</summary>

**Switch only the setup for SH1106**

```pascal
status := crisp_oled_begin_sh1106(1, 60, 2);
```

**Native STM32 whole-string drawing on SSD1306**

```pascal
{ Use the external declarations from the native SSD1306 example. }
status := crisp_oled_begin(1, 60);
status := crisp_oled_fill(0);
message := 'CRISPLIB        ';
status := crisp_oled_text(4, 5, message, 8, 1);
status := crisp_oled_show;
```

**STM32 buffered SSD1306**

```pascal
{ In the declaration section }
function clcircuit(service, a, b, c, d: integer): integer; extern;

{ In the program body, with result declared as integer }
{ Begin buffered SSD1306 }
result := clcircuit(43, 1, 60, 0, 0);

{ Fill }
result := clcircuit(44, 0, 0, 0, 0);

{ Draw one character }
result := clcircuit(45, 4, 5, 1, 67);

{ Show }
result := clcircuit(46, 0, 0, 0, 0);
```

**STM32 buffered SH1106**

```pascal
{ In the declaration section }
function clcircuit(service, a, b, c, d: integer): integer; extern;

{ In the program body, with result declared as integer }
{ Begin buffered SH1106 }
result := clcircuit(43, 1, 60, 1, 2);

{ Fill }
result := clcircuit(44, 0, 0, 0, 0);

{ Draw one character }
result := clcircuit(45, 4, 5, 1, 67);

{ Show }
result := clcircuit(46, 0, 0, 0, 0);
```

**SSD1306 low-memory page mode**

```pascal
{ In the declaration section }
function clcircuit(service, a, b, c, d: integer): integer; extern;

{ In the program body, with result declared as integer }
{ Begin SSD1306 page mode }
result := clcircuit(30, 19, 18, 60, 0);

{ Write SSD1306 page byte }
result := clcircuit(31, 2450, 60, 1023, 165);
```

</details>

## Wiring, native builds, and complete programs

- [SSD1306 wiring and native programs](../stm32-ssd1306.md)
- [SH1106 wiring and native programs](../stm32-sh1106.md)
- [Low-memory SSD1306 page examples](../pico-spi-sensors.md#calling-the-provider)
