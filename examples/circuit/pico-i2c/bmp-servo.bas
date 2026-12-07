10 REM SPDX-License-Identifier: MIT
20 step% = 2
21 IF FNclcircuit(34,0,0,0,0) <> -1 THEN GOTO 600
30 step% = 3
31 IF FNclcircuit(32,5,4,118,0) <> -3 THEN GOTO 600
40 step% = 4
41 IF FNclcircuit(32,5,4,119,0) <> 0 THEN GOTO 600
50 step% = 5
51 IF FNclcircuit(33,5,4,119,0) <> 0 THEN GOTO 600
60 step% = 6
61 IF FNclcircuit(34,0,0,0,0) <> 2750 THEN GOTO 600
70 step% = 7
71 IF FNclcircuit(34,1,0,0,0) <> 9876 THEN GOTO 600
80 step% = 8
81 IF FNclcircuit(33,5,4,118,0) <> -3 THEN GOTO 600
90 step% = 9
91 IF FNclcircuit(34,1,0,0,0) <> -1 THEN GOTO 600
100 step% = 10
101 IF FNclcircuit(35,5,1,1,0) <> -1 THEN GOTO 600
110 step% = 11
111 IF FNclcircuit(35,9,0,1,0) <> -1 THEN GOTO 600
120 step% = 12
121 IF FNclcircuit(35,9,2,0,0) <> -1 THEN GOTO 600
130 step% = 13
131 IF FNclcircuit(35,9,2,1639,0) <> -1 THEN GOTO 600
140 step% = 14
141 IF FNclcircuit(35,9,1,6,0) <> 0 THEN GOTO 600
150 step% = 15
151 IF FNclcircuit(35,9,2,12,0) <> 0 THEN GOTO 600
550 PRINT "BUS OK"
560 END
600 PRINT "BUS ERROR STEP ";step%
610 END
