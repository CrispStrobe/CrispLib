1 REM SPDX-License-Identifier: MIT
10 REM Mpu6050 snapshot
20 result% = FNCircuitMpu6050Begin(14, 15, 104)
21 IF result% <> 0 THEN GOTO 900
30 result% = FNCircuitMpu6050Sample(14, 15, 104)
31 IF result% <> 0 THEN GOTO 900
40 result% = FNCircuitMpu6050AccelXByte(1)
41 IF result% <> 16 THEN GOTO 920
50 result% = FNCircuitMpu6050AccelYByte(1)
51 IF result% <> 224 THEN GOTO 920
60 result% = FNCircuitMpu6050GyroYByte(1)
61 IF result% <> 25 THEN GOTO 920
70 result% = FNCircuitMpu6050Sample(14, 15, 0)
71 IF result% <> -1 THEN GOTO 920
80 result% = FNCircuitMpu6050AccelXByte(0)
81 IF result% <> -1 THEN GOTO 920
800 PRINT "SENSOR OK"
810 END
900 IF result% = -7 THEN GOTO 930
910 GOTO 920
920 PRINT "SENSOR ERROR"
921 END
930 PRINT "SENSOR ID"
931 END
