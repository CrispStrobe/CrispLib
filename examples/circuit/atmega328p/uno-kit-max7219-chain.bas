REM SPDX-License-Identifier: MIT
REM Two matrices: D11 to DIN, D13 to CLK, D10 to LOAD. Serial at 9600.
PRINT FNCircuitMax7219Devices
PRINT FNCircuitMax7219Row(0, 0, 1)
PRINT FNCircuitMax7219Begin(9, 4)
status% = FNCircuitMax7219Begin(2, 4)
PRINT status%
IF status% <> 0 THEN END

PRINT FNCircuitMax7219Devices
PRINT FNCircuitMax7219Begin(2, 16)
PRINT FNCircuitMax7219Devices
PRINT FNCircuitMax7219Row(2, 0, 128)
PRINT FNCircuitMax7219Column(1, 8, 2)
PRINT FNCircuitMax7219Pixel(0, 7, 0, 2)
PRINT FNCircuitMax7219Brightness(-1, 4)
PRINT FNCircuitMax7219Sleep(0, 2)
PRINT FNCircuitMax7219Clear(2)
PRINT FNCircuitMax7219Row(0, 0, 128)
PRINT FNCircuitMax7219Row(1, 0, 8)
PRINT FNCircuitMax7219Pixel(1, 0, 1, 1)
PRINT FNCircuitMax7219Pixel(1, 0, 4, 0)
PRINT FNCircuitMax7219Column(1, 7, 129)
PRINT FNCircuitMax7219Brightness(1, 2)
PRINT FNCircuitMax7219Sleep(1, 1)
PRINT FNCircuitMax7219Sleep(1, 0)
PRINT FNCircuitMax7219Clear(0)
PRINT FNCircuitMax7219Row(0, 7, 2)
PRINT FNCircuitMax7219Devices
END
