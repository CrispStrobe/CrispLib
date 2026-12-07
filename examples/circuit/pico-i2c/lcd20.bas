1 REM SPDX-License-Identifier: MIT
2 REM Begin the 20x4 LCD and select it for PRINT output.
10 IF FNclcircuit(39,644,&27,1,1) <> 0 THEN GOTO 900
20 IF FNclcircuit(13,0,0,0,0) <> 0 THEN GOTO 900
30 IF FNclcircuit(40,1,0,0,0) <> 0 THEN GOTO 900
40 row% = 0: column% = 0: GOSUB 200
50 PRINT "CRISPLIB"
60 row% = 1: column% = 2: GOSUB 200
70 PRINT "READY"
80 row% = 2: column% = 0: GOSUB 200
90 PRINT "ROW-THREE"
100 row% = 3: column% = 15: GOSUB 200
110 PRINT "EDGE!"
120 IF FNclcircuit(40,0,0,0,0) <> 0 THEN GOTO 900
130 PRINT "LCD OK"
140 END

200 REM Set the LCD cursor.
210 IF FNclcircuit(11,row%,column%,0,0) <> 0 THEN GOTO 900
220 RETURN
900 status% = FNclcircuit(40,0,0,0,0)
910 PRINT "LCD ERROR"
920 END
