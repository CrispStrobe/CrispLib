1 REM SPDX-License-Identifier: MIT
2 REM The first signed code is the shunt drop in 10 microvolt steps. The other word is the raw bus register.
10 REM Ina219 snapshot
20 A%=0: B%=1: C%=64: CALL clbina219begin(A%, B%, C%, R%)
21 IF R% <> 0 THEN 900
30 A%=0: B%=1: C%=64: CALL clbina219sample(A%, B%, C%, R%)
31 IF R% <> 0 THEN 900
40 A%=0: CALL clbina219shuntbyte(A%, R%)
41 IF R% <> 30 THEN 920
50 A%=1: CALL clbina219shuntbyte(A%, R%)
51 IF R% <> 251 THEN 920
60 A%=1: CALL clbina219busbyte(A%, R%)
61 IF R% <> 37 THEN 920
70 A%=0: B%=1: C%=0: CALL clbina219sample(A%, B%, C%, R%)
71 IF R% <> -1 THEN 920
80 A%=0: CALL clbina219shuntbyte(A%, R%)
81 IF R% <> -1 THEN 920
800 R%=0: CALL clbsensorreport(R%)
810 END
900 CALL clbsensorreport(R%)
910 END
920 R%=1: CALL clbsensorreport(R%)
930 END
950 DATA 0
