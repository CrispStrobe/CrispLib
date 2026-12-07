10 REM SPDX-License-Identifier: MIT
20 status% = FNclcircuit(9,14,15,32,251)
30 IF status% <> -2 THEN GOTO 80
40 PRINT "I2C TIMEOUT"
50 status% = FNclcircuit(4,5,0,0,0)
60 status% = FNclcircuit(9,14,15,32,251)
70 IF status% = -2 THEN GOTO 490
80 IF status% <> 0 THEN GOTO 500
90 IF FNclcircuit(8,14,15,32,0) <> 251 THEN GOTO 500
100 IF FNclcircuit(8,14,15,33,0) <> -3 THEN GOTO 500
109 stage% = 2
110 IF FNclcircuit(10,14,15,39,1) <> 0 THEN GOTO 500
120 IF FNclcircuit(13,0,0,0,0) <> 0 THEN GOTO 500
130 IF FNclcircuit(12,67,0,0,0) <> 0 THEN GOTO 500
135 IF FNclcircuit(12,82,0,0,0) <> 0 THEN GOTO 500
140 IF FNclcircuit(12,73,0,0,0) <> 0 THEN GOTO 500
145 IF FNclcircuit(12,83,0,0,0) <> 0 THEN GOTO 500
150 IF FNclcircuit(12,80,0,0,0) <> 0 THEN GOTO 500
170 IF FNclcircuit(11,1,0,0,0) <> 0 THEN GOTO 500
180 IF FNclcircuit(12,79,0,0,0) <> 0 THEN GOTO 500
190 IF FNclcircuit(12,75,0,0,0) <> 0 THEN GOTO 500
199 stage% = 3
200 IF FNclcircuit(16,14,15,1,12) <> 0 THEN GOTO 500
210 IF FNclcircuit(14,14,15,0,0) <> 0 THEN GOTO 500
220 IF FNclcircuit(15,1,0,0,0) <> 12 THEN GOTO 500
230 IF FNclcircuit(17,14,15,1,0) <> 471 THEN GOTO 500
239 stage% = 4
240 IF FNclcircuit(18,14,15,97,3072) <> 0 THEN GOTO 500
250 IF FNclcircuit(19,14,15,97,0) <> 3072 THEN GOTO 500
259 stage% = 5
260 port% = 14 * 128 + 15
270 IF FNclcircuit(21,port%,80,255,195) <> 0 THEN GOTO 500
280 IF FNclcircuit(20,port%,80,255,0) <> 195 THEN GOTO 500
290 IF FNclcircuit(21,port%,81,255,166) <> 0 THEN GOTO 500
300 IF FNclcircuit(20,port%,81,255,0) <> 255 THEN GOTO 500
310 PRINT "I2C OK"
320 END
490 PRINT "I2C HELD"
495 END
500 PRINT "I2C ERROR AT ";
510 PRINT ;stage%
520 END
