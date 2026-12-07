1 REM SPDX-License-Identifier: MIT
2 REM Set the bus once, then call Begin and ReadClear.
10 bus% = 1
20 GOSUB 1000: REM TCS34725 Begin
30 IF status% <> 0 THEN GOTO 100
40 GOSUB 1100: REM TCS34725 ReadClear
50 IF counts% <> 50000 THEN GOTO 100
60 PRINT "SENSOR OK"
70 END
100 PRINT "SENSOR ERROR"
110 END

1000 REM TCS34725 Begin
1010 status% = FNclcircuit(36,bus%,&29,1,0)
1020 RETURN

1100 REM TCS34725 ReadClear returns counts or a negative status.
1110 counts% = FNclcircuit(37,bus%,&29,1,0)
1120 IF counts% <> 0 THEN RETURN
1130 low% = FNclcircuit(38,0,0,0,0)
1140 IF low% < 0 THEN counts% = low%: RETURN
1150 high% = FNclcircuit(38,0,1,0,0)
1160 IF high% < 0 THEN counts% = high%: RETURN
1170 counts% = high% * 256 + low%
1180 RETURN
