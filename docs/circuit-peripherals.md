# Circuit peripherals

Use these bindings from Brickwright's **Run in Circuit** action with a saved
circuit and one supported controller. The app maps logical pad numbers to the
wired model. For the Uno examples, D13 drives the LED, D2 samples the active-low
button, and A5 (19) and A4 (18) are SCL and SDA. The I²C fixture uses 4.7 kΩ
pull-ups to its supply. The motor fixture uses D9, D4 and D5 for the L293D
enable and two inputs. [CrispLib in Brickwright](https://github.com/CrispStrobe/brickwright/blob/main/docs/CRISPLIB.md)

## Consumer bindings

| Consumer | Calling convention |
| --- | --- |
| ACK EM BASIC | Assign numeric variables for the five operands and the result, then use `CALL clbcircuit(OP%,A%,B%,C%,D%,RESULT%)`. |
| CrispBASIC | Use `PROCpinMode`, `PROCdigitalWrite`, `FNdigitalRead`, and the helpers in `bindings/basic`. In the I²C helpers, `pins% = SCL * 256 + SDA`. Include `pcf8574.bas` before `hd44780.bas`. |
| CrispLogo | Use the compact C89 profile with `(clcircuit service a b c d)` as a reporter. |
| Cowgol | Include `circuit.coh` and use `ClCircuit(service, a, b, c, d)`. Use the include matching the EM word size. |
| ACK Pascal | Declare `function clcircuit(service, a, b, c, d: integer): integer; extern;`. The Circuit compiler links the provider. |

The EM routines return an integer and take four nonnegative operands.
Use zero for unused operands. Each EM program can address one LCD instance
at a time. The standalone C and CrispBASIC libraries can address multiple
instances by passing the bus and address on each operation.

| Service | Operands | Function |
| --- | --- | --- |
| 1 | pin, mode | Select input (0), output (1), or input with pull-up (2). |
| 2 | pin, level | Write output low (0) or high (1). |
| 3 | pin | Read solved digital level, 0 or 1. |
| 4 | milliseconds | Advance simulated time. |
| 5 | debounce state, level, samples | Return a new debounce state. Bit 0 holds the stable level. Start with state 0 or 1. |
| 6 | pin, duty %, period ms, cycles | Emit finite PWM on an output pin. Whole-millisecond high time rounds to nearest. End low. |
| 7 | enable, input A, input B, command | Coast (0), forward (1), reverse (2), or brake (3). Set all three as outputs first. The routine disables enable before changing direction. |
| 8 | SCL, SDA, address | Read the PCF8574 pin octet. Write 1 to a bit before using it as an input. |
| 9 | SCL, SDA, address, octet | Write the PCF8574 latch. Use 7-bit addresses 0x20–0x27 or 0x38–0x3f for the A variant. |
| 10 | SCL, SDA, address, backlight bit | Initialize and select a 16×2 display. |
| 11 | row, column | Move the cursor to a zero-based row and column. |
| 12 | character octet | Write one character. |
| 13 | None | Clear the display and return the cursor to home. |

Command success is 0. Read operations return their documented value.
`-1` denotes invalid arguments, `-5` unavailable EM transport, `-3` an
I²C NACK, and `-4` a held bus. CrispBASIC's native pin functions report
invalid arguments as BASIC errors. Initialize the LCD again after a failed
LCD transfer.

The LCD adapter assumes PCF8574 P0=RS, P1=R/W, P2=E, P3=active-high
backlight, and P4–P7=D4–D7. It waits between commands and drives the
enable strobe explicitly. The saved fixture powers the display's backlight
independently. The simulator transport supports single-controller I²C byte
transactions with START, ACK/NACK, STOP and a bounded wait for SCL to
rise. Register-oriented sensors that need combined or repeated-START
transfers require an extension to this transport.

Driver behavior follows the device datasheets, with original MIT-licensed
provider and binding code. [TI L293D](https://www.ti.com/lit/ds/symlink/l293d.pdf)
· [NXP PCF8574/PCF8574A](https://www.nxp.com/docs/en/data-sheet/PCF8574_PCF8574A.pdf)
· [Hitachi HD44780U](https://cdn-shop.adafruit.com/datasheets/HD44780.pdf)
· [NXP I²C specification](https://www.nxp.com/docs/en/user-guide/UM10204.pdf)
