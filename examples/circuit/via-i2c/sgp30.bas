1 REM SPDX-License-Identifier: MIT
10 REM Sgp30 snapshot
20 result% = FNCircuitSgp30Sample(14, 15, 88)
21 IF result% <> 0 THEN GOTO 900
30 result% = FNCircuitSgp30HydrogenByte(0)
31 IF result% <> 0 THEN GOTO 920
40 result% = FNCircuitSgp30HydrogenByte(1)
41 IF result% <> 38 THEN GOTO 920
50 result% = FNCircuitSgp30EthanolByte(1)
51 IF result% <> 26 THEN GOTO 920
60 result% = FNCircuitSgp30Sample(14, 15, 0)
61 IF result% <> -1 THEN GOTO 920
70 result% = FNCircuitSgp30HydrogenByte(0)
71 IF result% <> -1 THEN GOTO 920
800 PRINT "SENSOR OK"
810 END
900 IF result% = -9 THEN GOTO 930
910 GOTO 920
920 PRINT "SENSOR ERROR"
921 END
930 PRINT "SENSOR CRC"
931 END
