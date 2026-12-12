10 REM SPDX-License-Identifier: MIT
15 scl% = 19: sda% = 18
20 REM Initial cache
25 result% = FNCircuitTcs34725ClearByte(0)
30 IF result% <> -1 THEN GOTO 900
35 REM TCS34725 color
40 result% = FNCircuitTcs34725Begin(scl%, sda%, 41)
45 IF result% <> 0 THEN GOTO 900
50 result% = FNCircuitTcs34725Sample(scl%, sda%, 41)
55 IF result% <> 0 THEN GOTO 900
60 result% = FNCircuitTcs34725ClearByte(0)
65 IF result% <> 80 THEN GOTO 900
70 result% = FNCircuitTcs34725ClearByte(1)
75 IF result% <> 195 THEN GOTO 900
80 result% = FNCircuitTcs34725BlueByte(1)
85 IF result% <> 255 THEN GOTO 900
90 REM INA219 shunt and bus readings
95 result% = FNCircuitIna219Begin(scl%, sda%, 64)
100 IF result% <> 0 THEN GOTO 900
105 result% = FNCircuitIna219Sample(scl%, sda%, 64)
110 IF result% <> 0 THEN GOTO 900
115 result% = FNCircuitIna219ShuntByte(0)
120 IF result% <> 30 THEN GOTO 900
125 result% = FNCircuitIna219ShuntByte(1)
130 IF result% <> 251 THEN GOTO 900
135 result% = FNCircuitIna219BusByte(0)
140 IF result% <> 130 THEN GOTO 900
145 result% = FNCircuitIna219BusByte(1)
150 IF result% <> 37 THEN GOTO 900
155 REM MPU6050 acceleration and rotation
160 result% = FNCircuitMpu6050Begin(scl%, sda%, 104)
165 IF result% <> 0 THEN GOTO 900
170 result% = FNCircuitMpu6050Sample(scl%, sda%, 104)
175 IF result% <> 0 THEN GOTO 900
180 result% = FNCircuitMpu6050AccelYByte(0)
185 IF result% <> 0 THEN GOTO 900
190 result% = FNCircuitMpu6050AccelYByte(1)
195 IF result% <> 224 THEN GOTO 900
200 result% = FNCircuitMpu6050GyroXByte(0)
205 IF result% <> 196 THEN GOTO 900
210 result% = FNCircuitMpu6050GyroXByte(1)
215 IF result% <> 245 THEN GOTO 900
220 REM VEML7700 ambient and white light
225 result% = FNCircuitVeml7700Begin(scl%, sda%, 16)
230 IF result% <> 0 THEN GOTO 900
235 result% = FNCircuitVeml7700Sample(scl%, sda%, 16)
240 IF result% <> 0 THEN GOTO 900
245 result% = FNCircuitVeml7700AmbientByte(0)
250 IF result% <> 64 THEN GOTO 900
255 result% = FNCircuitVeml7700AmbientByte(1)
260 IF result% <> 156 THEN GOTO 900
265 result% = FNCircuitVeml7700WhiteByte(1)
270 IF result% <> 100 THEN GOTO 900
275 REM SGP30 raw gas readings
280 result% = FNCircuitSgp30Sample(scl%, sda%, 88)
285 IF result% <> 0 THEN GOTO 900
290 result% = FNCircuitSgp30HydrogenByte(0)
295 IF result% <> 0 THEN GOTO 900
300 result% = FNCircuitSgp30HydrogenByte(1)
305 IF result% <> 38 THEN GOTO 900
310 result% = FNCircuitSgp30EthanolByte(1)
315 IF result% <> 26 THEN GOTO 900
320 REM An unoccupied address must return NACK and clear the cache
325 result% = FNCircuitMpu6050Sample(scl%, sda%, 105)
330 IF result% <> -3 THEN GOTO 900
335 result% = FNCircuitMpu6050AccelYByte(0)
340 IF result% <> -1 THEN GOTO 900
345 PRINT "SENSOR OK"
350 END
900 IF result% < -9 OR result% > -7 THEN GOTO 940
905 IF FNCircuitTcs34725ClearByte(0) <> -1 THEN GOTO 940
910 PRINT "SENSOR FAULT"
915 PRINT result%
920 END
940 PRINT "SENSOR ERROR"
945 END
