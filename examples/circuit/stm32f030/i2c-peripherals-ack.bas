1 REM SPDX license MIT
2 REM PA0 is SCL, PA1 is SDA. The first transfer retries once on timeout.
10 OP%=9:A%=0:B%=1:C%=32:D%=251
20 CALL clbcircuit(OP%,A%,B%,C%,D%,R%)
30 IF R% <> -2 THEN 75
40 OP%=4:A%=5:B%=0:C%=0:D%=0
50 CALL clbcircuit(OP%,A%,B%,C%,D%,R%)
60 OP%=9:A%=0:B%=1:C%=32:D%=251
65 CALL clbcircuit(OP%,A%,B%,C%,D%,R%)
70 IF R% = -2 THEN 220
75 IF R% <> 0 THEN 240
80 I%=0
100 READ OP%,A%,B%,C%,D%,E%
110 CALL clbcircuit(OP%,A%,B%,C%,D%,R%)
120 IF R% <> E% THEN 240
130 I%=I%+1
140 IF I% < 23 THEN 100
200 F%=0
210 GOTO 250
220 F%=2
230 GOTO 250
240 F%=1
250 CALL clbreport(F%)
260 END
900 REM Read the expander port and verify an empty address NACKs.
1000 DATA 8,0,1,32,0,251
1010 DATA 8,0,1,33,0,-3
1020 REM Initialise the display and write CRISP at row 0, column 0.
1030 DATA 10,0,1,39,1,0
1040 DATA 13,0,0,0,0,0
1050 DATA 11,0,0,0,0,0
1060 DATA 12,67,0,0,0,0
1070 DATA 12,82,0,0,0,0
1080 DATA 12,73,0,0,0,0
1090 DATA 12,83,0,0,0,0
1100 DATA 12,80,0,0,0,0
1110 REM Write OK at row 1, column 2.
1120 DATA 11,1,2,0,0,0
1130 DATA 12,79,0,0,0,0
1140 DATA 12,75,0,0,0,0
1150 REM Set and read the clock, then write and read the DAC.
1160 DATA 16,0,1,0,12,0
1170 DATA 14,0,1,0,0,0
1180 DATA 15,0,0,0,0,12
1190 DATA 17,0,1,1,0,471
1200 DATA 18,0,1,97,3072,0
1210 DATA 19,0,1,97,0,3072
1220 REM Write and read byte 255 on both EEPROMs. WP blocks the second write.
1230 DATA 21,1,80,255,195,0
1240 DATA 20,1,80,255,0,195
1250 DATA 21,1,81,255,166,0
1260 DATA 20,1,81,255,0,255
