10 REM Shift registers, seven-segment digit, and TMP36
11 CALL clbviainit(R%)
12 IF R% <> 0 THEN 900
20 A%=9: B%=8: C%=13: D%=165: CALL clbshift595write(A%, B%, C%, D%, R%)
21 IF R% <> 0 THEN 900
30 A%=9: B%=8: C%=13: D%=256: CALL clbshift595write(A%, B%, C%, D%, R%)
31 IF R% <> -1 THEN 900
40 A%=100: CALL clbdelayms(A%, R%)
41 IF R% <> 0 THEN 900
50 A%=15: B%=8: C%=14: CALL clbshift165read(A%, B%, C%, R%)
51 IF R% <> 165 THEN 900
60 A%=9: B%=8: C%=13: D%=10: CALL clbsegment595digit(A%, B%, C%, D%, R%)
61 IF R% <> 0 THEN 900
70 A%=100: CALL clbdelayms(A%, R%)
71 IF R% <> 0 THEN 900
80 A%=9: B%=8: C%=13: CALL clbsegment595clear(A%, B%, C%, R%)
81 IF R% <> 0 THEN 900
90 A%=8: B%=9: C%=11: D%=12: CALL clbadcselect(A%, B%, C%, D%, R%)
91 IF R% <> 0 THEN 900
100 A%=0: B%=0: CALL clbtmp36millivolts(A%, B%, R%)
101 IF R% <> -1 THEN 900
110 A%=0: B%=5000: CALL clbtmp36millivolts(A%, B%, R%)
111 IF R% <> 747 THEN 900
120 A%=100: CALL clbdelayms(A%, R%)
121 IF R% <> 0 THEN 900
700 A%=0: B%=5000: CALL clbtmp36millivolts(A%, B%, R%)
710 IF R% = 400 THEN 820
720 IF R% <> 747 THEN 900
800 PRINT "BUS OK"
810 END
820 PRINT "LIVE OK"
830 GOTO 800
900 PRINT "BUS ERROR"
910 END
950 DATA 0
