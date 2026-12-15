10 REM Shift registers, seven-segment digit and TMP36
20 A%=0: B%=2: C%=1: D%=165: CALL clbshift595write(A%, B%, C%, D%, R%)
21 IF R% <> 0 THEN 900
30 A%=100: CALL clbdelayms(A%, R%)
31 IF R% <> 0 THEN 900
40 A%=7: B%=2: C%=5: CALL clbshift165read(A%, B%, C%, R%)
41 IF R% <> 165 THEN 900
50 A%=0: B%=2: C%=1: D%=10: CALL clbsegment595digit(A%, B%, C%, D%, R%)
51 IF R% <> 0 THEN 900
60 A%=100: CALL clbdelayms(A%, R%)
61 IF R% <> 0 THEN 900
70 A%=0: B%=2: C%=1: CALL clbsegment595clear(A%, B%, C%, R%)
71 IF R% <> 0 THEN 900
120 A%=2: B%=3: C%=6: D%=4: CALL clbadcselect(A%, B%, C%, D%, R%)
121 IF R% <> 0 THEN 900
130 A%=0: B%=5000: CALL clbtmp36millivolts(A%, B%, R%)
131 IF R% <> 747 THEN 900
140 A%=100: CALL clbdelayms(A%, R%)
141 IF R% <> 0 THEN 900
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
