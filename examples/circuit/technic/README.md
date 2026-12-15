# Technic controller examples

The portable C provider in `c/ports/technic.c` encodes the ESP32 bridge's UART
frame and operates a pair of isolated handset contacts through a supplied GPIO
writer. Link it with the Circuit provider for the target to run `contacts.c`.
The Pascal, ACK BASIC, CrispBASIC, CrispLogo and Cowgol contact samples use the existing Circuit service.

The `bridge` examples cover C, Pascal, Modula-2, CrispBASIC, ACK BASIC, Cowgol,
CrispLogo, JavaScript and Python. They produce `TDKHHH` followed by a line
ending, for MK port A at 3 out of 7. These are frame examples. A hardware
serial client sends `TB\n`, waits for the bind signal to finish, refreshes the
motor frame every 100 ms while running and sends `TDHHHH\n` to stop. Use an
LF line ending on the wire. The bridge expects 115200 baud, 8N1, common ground
and a 3.3 V signal on ESP32-S3 GPIO16. Level-shift a 5 V Arduino TX pin.

For direct MK 4.0 control from MicroPython on a BLE-capable ESP32 or Pico W,
copy `bindings/micropython/technic.py` to the board. The demo sends one
short move then neutral. The receiver listens to BLE advertisements.
The CaDA path uses measured handset contacts and isolated switches.
