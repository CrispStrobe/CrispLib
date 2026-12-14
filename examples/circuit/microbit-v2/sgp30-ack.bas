1 REM SPDX-License-Identifier: MIT
10 REM Sgp30 snapshot
20 A%=0: B%=1: C%=88: CALL clbsgp30sample(A%, B%, C%, R%)
21 IF R% <> 0 THEN 900
30 A%=0: CALL clbsgp30hydrogenbyte(A%, R%)
31 IF R% <> 0 THEN 920
40 A%=1: CALL clbsgp30hydrogenbyte(A%, R%)
41 IF R% <> 38 THEN 920
50 A%=1: CALL clbsgp30ethanolbyte(A%, R%)
51 IF R% <> 26 THEN 920
60 A%=0: B%=1: C%=0: CALL clbsgp30sample(A%, B%, C%, R%)
61 IF R% <> -1 THEN 920
70 A%=0: CALL clbsgp30hydrogenbyte(A%, R%)
71 IF R% <> -1 THEN 920
800 R%=0: CALL clbsensorreport(R%)
810 END
900 CALL clbsensorreport(R%)
910 END
920 R%=1: CALL clbsensorreport(R%)
930 END
950 DATA 0
