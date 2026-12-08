1 REM SPDX-License-Identifier: MIT
2 REM Bind the pins once, then use the motor subroutines.
10 enable% = 10: inputA% = 9: inputB% = 8
20 GOSUB 1000: REM L293D Begin
30 IF motor% < 0 THEN GOTO 900
40 delay% = 40: GOSUB 1500
50 GOSUB 1100: REM Forward
60 delay% = 250: GOSUB 1500
70 GOSUB 1300: REM Coast
80 delay% = 160: GOSUB 1500
90 GOSUB 1200: REM Reverse
100 delay% = 260: GOSUB 1500
110 GOSUB 1400: REM Brake
120 delay% = 120: GOSUB 1500
130 GOSUB 1300: REM Coast
140 PRINT "MOTOR OK"
150 END

900 IF motor% < 0 THEN GOTO 920
910 released% = FNclcircuit(42,motor%,0,0,0)
920 PRINT "MOTOR ERROR"
930 END

1000 REM L293D Begin
1010 motor% = FNclcircuit(41,enable%,inputA%,inputB%,0)
1020 RETURN
1100 REM Forward
1110 IF FNclcircuit(42,motor%,1,0,0) <> 0 THEN GOTO 900
1120 RETURN
1200 REM Reverse
1210 IF FNclcircuit(42,motor%,2,0,0) <> 0 THEN GOTO 900
1220 RETURN
1300 REM Coast
1310 IF FNclcircuit(42,motor%,0,0,0) <> 0 THEN GOTO 900
1320 RETURN
1400 REM Brake
1410 IF FNclcircuit(42,motor%,3,0,0) <> 0 THEN GOTO 900
1420 RETURN
1500 REM Wait
1510 IF FNclcircuit(4,delay%,0,0,0) <> 0 THEN GOTO 900
1520 RETURN
