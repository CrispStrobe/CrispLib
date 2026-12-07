10 REM SPDX-License-Identifier: MIT
20 IF FNclcircuit(7,2,1,0,1) <> 0 THEN GOTO 300
30 IF FNclcircuit(4,200,0,0,0) <> 0 THEN GOTO 300
40 IF FNclcircuit(7,2,1,0,0) <> 0 THEN GOTO 300
50 IF FNclcircuit(4,20,0,0,0) <> 0 THEN GOTO 300
60 IF FNclcircuit(7,2,1,0,2) <> 0 THEN GOTO 300
70 IF FNclcircuit(4,220,0,0,0) <> 0 THEN GOTO 300
80 IF FNclcircuit(7,2,1,0,3) <> 0 THEN GOTO 300
90 IF FNclcircuit(4,80,0,0,0) <> 0 THEN GOTO 300
100 IF FNclcircuit(7,2,1,0,0) <> 0 THEN GOTO 300
110 PRINT "MOTOR OK"
120 END
300 released% = FNclcircuit(7,2,1,0,0)
310 PRINT "MOTOR ERROR"
320 END
