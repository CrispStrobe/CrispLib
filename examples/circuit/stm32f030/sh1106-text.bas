1 REM SPDX-License-Identifier: MIT
2 REM Draw at pixel coordinates and send the finished frame with Show.
10 GOSUB 1000: REM Begin
20 GOSUB 1100: REM Fill black
30 x% = 0: y% = 5: GOSUB 1200
40 PRINT "SH1106"
50 x% = 20: y% = 23: GOSUB 1200
60 PRINT "OLED-READY"
70 x% = 126: y% = 61: GOSUB 1200
80 PRINT "X"
90 GOSUB 1300: REM Show
100 PRINT "OLED OK"
110 END

900 status% = FNclcircuit(47,0,0,0,0)
910 PRINT "OLED ERROR"
920 END

1000 REM Begin SH1106 at 0x3C with visible RAM column 2.
1010 IF FNclcircuit(43,1,60,1,2) <> 0 THEN GOTO 900
1020 RETURN
1100 REM Fill black.
1110 IF FNclcircuit(44,0,0,0,0) <> 0 THEN GOTO 900
1120 RETURN
1200 REM Direct PRINT to the local frame at x%, y% in white.
1210 IF FNclcircuit(47,1,x%,y%,1) <> 0 THEN GOTO 900
1220 RETURN
1300 REM Restore serial output and show the finished frame.
1310 IF FNclcircuit(47,0,0,0,0) <> 0 THEN GOTO 900
1320 IF FNclcircuit(46,0,0,0,0) <> 0 THEN GOTO 900
1330 RETURN
