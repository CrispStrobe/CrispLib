1 REM SPDX-License-Identifier: MIT
2 REM Combine the cached low and high bytes as low + 256 * high to get the light reading in lux.
10 REM Read both bytes of 40,000 lux
20 result% = FNCircuitLightBegin(14, 15, 92)
21 IF result% <> 0 THEN GOTO 920
30 result% = FNCircuitLightSample(14, 15, 92)
31 IF result% <> 0 THEN GOTO 920
40 result% = FNCircuitLightLowByte()
41 IF result% <> 64 THEN GOTO 920
50 result% = FNCircuitLightHighByte()
51 IF result% <> 156 THEN GOTO 920
60 result% = FNCircuitLightSample(14, 15, 0)
61 IF result% <> -1 THEN GOTO 920
70 result% = FNCircuitLightLowByte()
71 IF result% <> -1 THEN GOTO 920
800 PRINT "BUS OK"
810 END
920 PRINT "BUS ERROR"
921 END
