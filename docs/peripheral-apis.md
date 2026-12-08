# Using CrispLib peripherals

Start with the [Circuit library setup](circuit-api/README.md) and choose
a [device reference](../README.md#circuit-peripheral-libraries). The
device pages explain the calls in ACK EM BASIC, CrispBASIC, CrispLogo,
Cowgol, and ACK Pascal.

For an LCD program, begin the display, choose a cursor position, then
write a string. For a buffered OLED, show the frame once after drawing.
For a color, motion, or gas sensor, take a snapshot before reading the
individual fields so they describe the same measurement.

[HD44780 character LCD](circuit-api/hd44780.md) ·
[SSD1306 OLED](circuit-api/ssd1306.md) ·
[SH1106 OLED](circuit-api/sh1106.md) ·
[TCS34725 color sensor](circuit-api/tcs34725.md)

Use the wiring and build link on the device page for a native ROM,
HEX, or UF2 image. When you need the transport contract for a new
board or language port, use the [provider ABI](circuit-peripherals.md).
