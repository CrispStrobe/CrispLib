1 REM SPDX-License-Identifier: MIT
2 REM The first signed code is the shunt drop in 10 microvolt steps. The other word is the raw bus register.
10 REM Ina219 snapshot
12 CALL clbviai2cinit(R%)
13 IF R% <> 0 THEN 920
20 A%=14: B%=15: C%=64: CALL clbina219begin(A%, B%, C%, R%)
21 IF R% <> 0 THEN 900
30 A%=14: B%=15: C%=64: CALL clbina219sample(A%, B%, C%, R%)
31 IF R% <> 0 THEN 900
40 A%=0: CALL clbina219shuntbyte(A%, R%)
41 IF R% <> 30 THEN 920
50 A%=1: CALL clbina219shuntbyte(A%, R%)
51 IF R% <> 251 THEN 920
60 A%=1: CALL clbina219busbyte(A%, R%)
61 IF R% <> 37 THEN 920
70 A%=14: B%=15: C%=0: CALL clbina219sample(A%, B%, C%, R%)
71 IF R% <> -1 THEN 920
80 A%=0: CALL clbina219shuntbyte(A%, R%)
81 IF R% <> -1 THEN 920
800 PRINT "SENSOR OK"
810 END
900 IF R% = -7 THEN 930
901 IF R% = -8 THEN 932
902 IF R% = -9 THEN 934
910 GOTO 920
920 PRINT "SENSOR ERROR"
921 END
930 PRINT "SENSOR FAULT -7"
931 END
932 PRINT "SENSOR FAULT -8"
933 END
934 PRINT "SENSOR FAULT -9"
935 END
950 DATA 0
