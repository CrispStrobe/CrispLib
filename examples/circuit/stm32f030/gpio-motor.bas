10 REM SPDX-License-Identifier: MIT
20 REM STM32F030F4: button PA2, servo PA3, bridge PA4-PA6, LED PA7
30 IF FNclcircuit(3,99,0,0,0) <> -1 THEN GOTO 900
40 IF FNclcircuit(1,9,1,0,0) <> -1 THEN GOTO 900
50 IF FNclcircuit(1,2,3,0,0) <> -1 THEN GOTO 900
60 IF FNclcircuit(1,2,2,0,0) <> 0 THEN GOTO 900
70 IF FNclcircuit(2,2,1,0,0) <> -1 THEN GOTO 900
80 IF FNclcircuit(3,2,0,0,0) <> 1 THEN GOTO 900
90 IF FNclcircuit(1,7,1,0,0) <> 0 THEN GOTO 900
100 IF FNclcircuit(2,7,1,0,0) <> 0 THEN GOTO 900
110 IF FNclcircuit(3,7,0,0,0) <> 1 THEN GOTO 900
120 IF FNclcircuit(4,10,0,0,0) <> 0 THEN GOTO 900
130 IF FNclcircuit(2,7,0,0,0) <> 0 THEN GOTO 900
140 button% = 1
150 PRINT "PRESS"
160 REPEAT
170   GOSUB 700
180 UNTIL button% = 0
190 PRINT "RELEASE"
200 REPEAT
210   GOSUB 700
220 UNTIL button% = 1
230 PRINT "PWM"
240 IF FNclcircuit(6,2,25,20,1) <> -1 THEN GOTO 900
250 IF FNclcircuit(6,7,101,20,1) <> -1 THEN GOTO 900
260 IF FNclcircuit(6,7,25,0,1) <> -1 THEN GOTO 900
270 IF FNclcircuit(6,7,25,20,1639) <> -1 THEN GOTO 900
280 IF FNclcircuit(6,7,25,20,3) <> 0 THEN GOTO 900
290 IF FNclcircuit(6,7,0,20,1) <> 0 THEN GOTO 900
300 IF FNclcircuit(6,7,100,20,1) <> 0 THEN GOTO 900
310 IF FNclcircuit(3,7,0,0,0) <> 0 THEN GOTO 900
320 PRINT "MOTOR"
330 IF FNclcircuit(7,6,4,5,1) <> -1 THEN GOTO 900
340 IF FNclcircuit(1,6,1,0,0) <> 0 THEN GOTO 900
350 IF FNclcircuit(1,4,1,0,0) <> 0 THEN GOTO 900
360 IF FNclcircuit(1,5,1,0,0) <> 0 THEN GOTO 900
370 IF FNclcircuit(7,6,4,4,1) <> -1 THEN GOTO 900
380 IF FNclcircuit(7,6,4,5,1) <> 0 THEN GOTO 900
390 IF FNclcircuit(7,6,4,5,4) <> -1 THEN GOTO 900
400 IF FNclcircuit(4,200,0,0,0) <> 0 THEN GOTO 900
410 IF FNclcircuit(7,6,4,5,0) <> 0 THEN GOTO 900
420 IF FNclcircuit(4,20,0,0,0) <> 0 THEN GOTO 900
430 IF FNclcircuit(7,6,4,5,2) <> 0 THEN GOTO 900
440 IF FNclcircuit(4,220,0,0,0) <> 0 THEN GOTO 900
450 IF FNclcircuit(7,6,4,5,3) <> 0 THEN GOTO 900
460 IF FNclcircuit(4,80,0,0,0) <> 0 THEN GOTO 900
470 IF FNclcircuit(7,6,4,5,0) <> 0 THEN GOTO 900
480 IF FNclcircuit(3,6,0,0,0) <> 0 THEN GOTO 900
490 PRINT "SERVO"
500 IF FNclcircuit(35,3,0,4,0) <> -1 THEN GOTO 900
510 IF FNclcircuit(35,3,2,1639,0) <> -1 THEN GOTO 900
520 IF FNclcircuit(35,9,2,4,0) <> -1 THEN GOTO 900
530 IF FNclcircuit(35,3,1,5,0) <> 0 THEN GOTO 900
540 IF FNclcircuit(35,3,2,5,0) <> 0 THEN GOTO 900
550 IF FNclcircuit(3,3,0,0,0) <> 0 THEN GOTO 900
560 PRINT "GPIO OK"
570 END
700 IF FNclcircuit(4,4,0,0,0) <> 0 THEN GOTO 900
710 button% = FNclcircuit(5,button%,FNclcircuit(3,2,0,0,0),3,0)
720 IF button% < 0 THEN GOTO 900
730 RETURN
900 safe% = FNclcircuit(7,6,4,5,0)
910 PRINT "GPIO ERROR"
920 END
