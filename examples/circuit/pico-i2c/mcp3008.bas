1 REM SPDX-License-Identifier: MIT
2 REM The SPI ADC returns codes 0 to 1023. A single-ended input at half the reference reads about 512.
10 REM Read the MCP3008 divider inputs
20 result% = FNCircuitAdcSelect(18, 19, 20, 16)
21 IF result% <> 0 THEN GOTO 920
30 result% = FNCircuitAdcReadSingle(0)
31 IF result% <> 512 THEN GOTO 920
40 result% = FNCircuitAdcReadSingle(3)
41 IF result% <> 767 THEN GOTO 920
50 result% = FNCircuitAdcReadDifferential(0)
51 IF result% <> 512 THEN GOTO 920
60 result% = FNCircuitAdcReadSingle(8)
61 IF result% <> -1 THEN GOTO 920
800 PRINT "BUS OK"
810 END
920 PRINT "BUS ERROR"
921 END
