10 REM HD44780 16x2 LCD
20 A%=6: B%=7: C%=38: D%=1: CALL clblcd16begin(A%, B%, C%, D%, R%)
21 IF R% <> -3 THEN 900
30 A%=6: B%=7: C%=39: D%=1: CALL clblcd16begin(A%, B%, C%, D%, R%)
31 IF R% <> 0 THEN 900
40 CALL clblcd16clear(R%)
41 IF R% <> 0 THEN 900
50 A%=0: B%=0: CALL clblcd16cursor(A%, B%, R%)
51 IF R% <> 0 THEN 900
60 A%=72: CALL clblcd16put(A%, R%)
61 IF R% <> 0 THEN 900
70 A%=73: CALL clblcd16put(A%, R%)
71 IF R% <> 0 THEN 900
80 A%=2: B%=1: CALL clblcd16cursor(A%, B%, R%)
81 IF R% <> 0 THEN 900
90 A%=79: CALL clblcd16put(A%, R%)
91 IF R% <> 0 THEN 900
100 A%=75: CALL clblcd16put(A%, R%)
101 IF R% <> 0 THEN 900
800 PRINT "BUS OK"
810 END
900 PRINT "BUS ERROR"
910 END
950 DATA 0
