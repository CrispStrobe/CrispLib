1 REM SPDX-License-Identifier: MIT
10 REM Read back February 29. SCL is PA0 and SDA is PA1.
20 SCL%=0: SDA%=1
30 YEAR%=2023: MONTH%=2: DAY%=29
40 HOUR%=23: MINUTE%=58: SECOND%=59
50 CALL clbrtcsetdatetime(YEAR%,MONTH%,DAY%,HOUR%,MINUTE%,SECOND%,R%)
55 IF R% <> -1 THEN 900
60 YEAR%=2024
70 CALL clbrtcsetdatetime(YEAR%,MONTH%,DAY%,HOUR%,MINUTE%,SECOND%,R%)
75 IF R% <> 0 THEN 900
80 CALL clbrtcreadclock(SCL%,SDA%,R%)
85 IF R% <> 0 THEN 900
90 CALL clbrtcyear(R%)
95 IF R% <> 24 THEN 900
100 CALL clbrtcmonth(R%)
105 IF R% <> 2 THEN 900
110 CALL clbrtcday(R%)
115 IF R% <> 29 THEN 900
120 CALL clbrtchour(R%)
125 IF R% <> 23 THEN 900
130 CALL clbrtcminute(R%)
135 IF R% <> 58 THEN 900
140 CALL clbrtcsecond(R%)
145 IF R% <> 59 THEN 900
150 CALL clbrtcweekday(R%)
155 IF R% <> 5 THEN 900
800 R%=0: CALL clbreport(R%)
810 END
900 R%=1: CALL clbreport(R%)
910 END
950 DATA 0
