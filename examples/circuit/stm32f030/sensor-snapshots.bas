1 REM SPDX-License-Identifier: MIT
5 REM A cache must initially be empty.
10 result% = FNclcircuit(38,0,0,0,0): IF result% <> -1 THEN GOTO 700
15 REM TCS34725 clear, red, green and blue registers.
20 result% = FNclcircuit(36,1,41,1,0): IF result% <> 0 THEN GOTO 700
30 result% = FNclcircuit(37,1,41,1,0): IF result% <> 0 THEN GOTO 700
40 result% = FNclcircuit(38,0,0,0,0): IF result% <> 80 THEN GOTO 700
50 result% = FNclcircuit(38,0,1,0,0): IF result% <> 195 THEN GOTO 700
60 result% = FNclcircuit(38,1,0,0,0): IF result% <> 0 THEN GOTO 700
70 result% = FNclcircuit(38,1,1,0,0): IF result% <> 1 THEN GOTO 700
80 result% = FNclcircuit(38,2,0,0,0): IF result% <> 11 THEN GOTO 700
90 result% = FNclcircuit(38,2,1,0,0): IF result% <> 118 THEN GOTO 700
100 result% = FNclcircuit(38,3,0,0,0): IF result% <> 255 THEN GOTO 700
110 result% = FNclcircuit(38,3,1,0,0): IF result% <> 255 THEN GOTO 700
120 result% = FNclcircuit(38,4,0,0,0): IF result% <> -1 THEN GOTO 700
125 REM INA219 shunt and bus registers.
130 result% = FNclcircuit(36,1,64,2,0): IF result% <> 0 THEN GOTO 700
140 result% = FNclcircuit(37,1,64,2,0): IF result% <> 0 THEN GOTO 700
150 result% = FNclcircuit(38,0,0,0,0): IF result% <> 30 THEN GOTO 700
160 result% = FNclcircuit(38,0,1,0,0): IF result% <> 251 THEN GOTO 700
170 result% = FNclcircuit(38,1,0,0,0): IF result% <> 130 THEN GOTO 700
180 result% = FNclcircuit(38,1,1,0,0): IF result% <> 37 THEN GOTO 700
190 result% = FNclcircuit(38,2,0,0,0): IF result% <> -1 THEN GOTO 700
195 REM MPU6050 acceleration, temperature and gyroscope.
200 result% = FNclcircuit(36,1,104,3,0): IF result% <> 0 THEN GOTO 700
210 result% = FNclcircuit(37,1,104,3,0): IF result% <> 0 THEN GOTO 700
220 result% = FNclcircuit(38,0,0,0,0): IF result% <> 0 THEN GOTO 700
230 result% = FNclcircuit(38,0,1,0,0): IF result% <> 16 THEN GOTO 700
240 result% = FNclcircuit(38,1,0,0,0): IF result% <> 0 THEN GOTO 700
250 result% = FNclcircuit(38,1,1,0,0): IF result% <> 224 THEN GOTO 700
260 result% = FNclcircuit(38,2,0,0,0): IF result% <> 0 THEN GOTO 700
270 result% = FNclcircuit(38,2,1,0,0): IF result% <> 64 THEN GOTO 700
280 result% = FNclcircuit(38,3,0,0,0): IF result% <> 176 THEN GOTO 700
290 result% = FNclcircuit(38,3,1,0,0): IF result% <> 79 THEN GOTO 700
300 result% = FNclcircuit(38,4,0,0,0): IF result% <> 196 THEN GOTO 700
310 result% = FNclcircuit(38,4,1,0,0): IF result% <> 245 THEN GOTO 700
320 result% = FNclcircuit(38,5,0,0,0): IF result% <> 150 THEN GOTO 700
330 result% = FNclcircuit(38,5,1,0,0): IF result% <> 25 THEN GOTO 700
340 result% = FNclcircuit(38,6,0,0,0): IF result% <> 0 THEN GOTO 700
350 result% = FNclcircuit(38,6,1,0,0): IF result% <> 0 THEN GOTO 700
360 result% = FNclcircuit(38,7,0,0,0): IF result% <> -1 THEN GOTO 700
365 REM VEML7700 ambient and white light.
370 result% = FNclcircuit(36,1,16,4,0): IF result% <> 0 THEN GOTO 700
380 result% = FNclcircuit(37,1,16,4,0): IF result% <> 0 THEN GOTO 700
390 result% = FNclcircuit(38,0,0,0,0): IF result% <> 64 THEN GOTO 700
400 result% = FNclcircuit(38,0,1,0,0): IF result% <> 156 THEN GOTO 700
410 result% = FNclcircuit(38,1,0,0,0): IF result% <> 0 THEN GOTO 700
420 result% = FNclcircuit(38,1,1,0,0): IF result% <> 100 THEN GOTO 700
430 result% = FNclcircuit(38,2,0,0,0): IF result% <> -1 THEN GOTO 700
435 REM SGP30 raw hydrogen and ethanol signals with CRC.
440 result% = FNclcircuit(37,1,88,5,0): IF result% <> 0 THEN GOTO 700
450 result% = FNclcircuit(38,0,0,0,0): IF result% <> 0 THEN GOTO 700
460 result% = FNclcircuit(38,0,1,0,0): IF result% <> 38 THEN GOTO 700
470 result% = FNclcircuit(38,1,0,0,0): IF result% <> 0 THEN GOTO 700
480 result% = FNclcircuit(38,1,1,0,0): IF result% <> 26 THEN GOTO 700
490 result% = FNclcircuit(38,2,0,0,0): IF result% <> -1 THEN GOTO 700
495 REM A NACK invalidates the previously cached sample.
500 result% = FNclcircuit(37,1,105,3,0): IF result% <> -3 THEN GOTO 700
510 result% = FNclcircuit(38,0,0,0,0): IF result% <> -1 THEN GOTO 700
520 result% = FNclcircuit(37,1,41,3,0): IF result% <> -1 THEN GOTO 700
530 result% = FNclcircuit(37,2,41,1,0): IF result% <> -1 THEN GOTO 700
540 result% = FNclcircuit(38,0,2,0,0): IF result% <> -1 THEN GOTO 700
650 PRINT "SENSOR OK"
660 END
700 IF result% >= 0 THEN GOTO 740
710 IF FNclcircuit(38,0,0,0,0) <> -1 THEN GOTO 740
720 PRINT "SENSOR FAULT": PRINT result%
730 END
740 PRINT "SENSOR ERROR"
750 END
