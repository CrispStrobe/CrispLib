10 REM SPDX-License-Identifier: MIT
20 IF FNCircuitRgbBegin(0) <> 0 THEN PRINT "RGB setup failed": END
30 ignored% = FNCircuitRgbWrite(64, 128, 255)
40 ignored% = FNCircuitKitWait(100)
50 ignored% = FNCircuitRgbBrightness(128)
60 ignored% = FNCircuitKitWait(100)
70 ignored% = FNCircuitRgbClear
