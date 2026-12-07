1 REM SPDX license MIT
2 REM Start the color sensor and read the clear-light channel.
10 BUS%=1
20 CALL clbtcsbegin(BUS%,STATUS%)
30 IF STATUS% <> 0 THEN 100
40 CALL clbtcsreadclear(BUS%,LOW%,HIGH%,STATUS%)
45 IF STATUS% <> 0 THEN 100
50 IF LOW% <> 80 THEN 100
55 IF HIGH% <> 195 THEN 100
60 STATUS%=0
70 GOTO 110
100 STATUS%=1
110 CALL clbreport(STATUS%)
120 END
