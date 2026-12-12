10 REM SPDX-License-Identifier: MIT
20 A%=0: CALL clbadcreadsingle(A%,RESULT%)
21 IF RESULT% <> -1 THEN 900
30 A%=13: B%=15: C%=11: CALL clbmatrixselect(A%,B%,C%,RESULT%)
31 IF RESULT% <> -1 THEN 900
40 A%=13: B%=15: C%=19: CALL clbmatrixselect(A%,B%,C%,RESULT%)
41 IF RESULT% <> -1 THEN 900
50 A%=13: B%=15: C%=12: CALL clbmatrixselect(A%,B%,C%,RESULT%)
51 IF RESULT% <> 0 THEN 900
60 A%=0: CALL clbadcreadsingle(A%,RESULT%)
61 IF RESULT% <> -1 THEN 900
70 A%=16: CALL clbmatrixbegin(A%,RESULT%)
71 IF RESULT% <> -1 THEN 900
80 A%=7: CALL clbmatrixbegin(A%,RESULT%)
81 IF RESULT% <> 0 THEN 900
90 A%=10: B%=8: CALL clbmatrixrow(A%,B%,RESULT%)
91 IF RESULT% <> -1 THEN 900
100 A%=1: CALL clbmatrixtest(A%,RESULT%)
101 IF RESULT% <> 0 THEN 900
110 A%=0: CALL clbmatrixtest(A%,RESULT%)
111 IF RESULT% <> 0 THEN 900
120 A%=0: B%=129: CALL clbmatrixrow(A%,B%,RESULT%)
121 IF RESULT% <> 0 THEN 900
130 A%=1: B%=66: CALL clbmatrixrow(A%,B%,RESULT%)
131 IF RESULT% <> 0 THEN 900
140 A%=2: B%=36: CALL clbmatrixrow(A%,B%,RESULT%)
141 IF RESULT% <> 0 THEN 900
150 A%=3: B%=24: CALL clbmatrixrow(A%,B%,RESULT%)
151 IF RESULT% <> 0 THEN 900
160 A%=4: B%=24: CALL clbmatrixrow(A%,B%,RESULT%)
161 IF RESULT% <> 0 THEN 900
170 A%=5: B%=36: CALL clbmatrixrow(A%,B%,RESULT%)
171 IF RESULT% <> 0 THEN 900
180 A%=6: B%=66: CALL clbmatrixrow(A%,B%,RESULT%)
181 IF RESULT% <> 0 THEN 900
190 A%=7: B%=129: CALL clbmatrixrow(A%,B%,RESULT%)
191 IF RESULT% <> 0 THEN 900
200 A%=13: B%=15: C%=16: D%=14: CALL clbadcselect(A%,B%,C%,D%,RESULT%)
201 IF RESULT% <> 0 THEN 900
210 A%=8: CALL clbadcreadsingle(A%,RESULT%)
211 IF RESULT% <> -1 THEN 900
220 A%=0: CALL clbadcreadsingle(A%,RESULT%)
221 IF RESULT% <> 512 THEN 900
230 A%=1: CALL clbadcreadsingle(A%,RESULT%)
231 IF RESULT% <> 0 THEN 900
240 A%=2: CALL clbadcreadsingle(A%,RESULT%)
241 IF RESULT% <> 1023 THEN 900
250 A%=3: CALL clbadcreadsingle(A%,RESULT%)
251 IF RESULT% <> 767 THEN 900
260 A%=7: CALL clbadcreadsingle(A%,RESULT%)
261 IF RESULT% <> 1023 THEN 900
270 A%=0: CALL clbadcreaddifferential(A%,RESULT%)
271 IF RESULT% <> 512 THEN 900
280 A%=1: CALL clbadcreaddifferential(A%,RESULT%)
281 IF RESULT% <> 0 THEN 900
290 CALL clblightlowbyte(RESULT%)
291 IF RESULT% <> -1 THEN 900
300 A%=0: B%=1: C%=35: CALL clblightbegin(A%,B%,C%,RESULT%)
301 IF RESULT% <> -3 THEN 900
310 A%=0: B%=1: C%=92: CALL clblightbegin(A%,B%,C%,RESULT%)
311 IF RESULT% <> 0 THEN 900
320 A%=0: B%=1: C%=92: CALL clblightsample(A%,B%,C%,RESULT%)
321 IF RESULT% <> 0 THEN 900
330 CALL clblightlowbyte(RESULT%)
331 IF RESULT% <> 64 THEN 900
340 CALL clblighthighbyte(RESULT%)
341 IF RESULT% <> 156 THEN 900
350 A%=0: B%=1: C%=35: CALL clblightsample(A%,B%,C%,RESULT%)
351 IF RESULT% <> -3 THEN 900
360 CALL clblightlowbyte(RESULT%)
361 IF RESULT% <> -1 THEN 900
370 A%=0: B%=1: CALL clbangleraw(A%,B%,RESULT%)
371 IF RESULT% <> 3072 THEN 900
380 A%=0: B%=1: CALL clbanglefiltered(A%,B%,RESULT%)
381 IF RESULT% <> 3072 THEN 900
390 A%=0: B%=1: CALL clbanglemagnetstatus(A%,B%,RESULT%)
391 IF RESULT% <> 32 THEN 900
400 A%=0: B%=1: CALL clbanglegain(A%,B%,RESULT%)
401 IF RESULT% <> 128 THEN 900
410 A%=0: B%=1: CALL clbanglemagnitude(A%,B%,RESULT%)
411 IF RESULT% <> 3000 THEN 900
420 A%=0: B%=1: C%=61: CALL clboledpagebegin(A%,B%,C%,RESULT%)
421 IF RESULT% <> -3 THEN 900
430 A%=0: B%=1: C%=60: CALL clboledpagebegin(A%,B%,C%,RESULT%)
431 IF RESULT% <> 0 THEN 900
440 A%=0: B%=1: C%=60: D%=8: E%=0: F%=17: CALL clboledpagewrite(A%,B%,C%,D%,E%,F%,RESULT%)
441 IF RESULT% <> -1 THEN 900
450 A%=0: B%=1: C%=60: D%=2: E%=124: F%=24: CALL clboledpagewrite(A%,B%,C%,D%,E%,F%,RESULT%)
451 IF RESULT% <> 0 THEN 900
460 A%=0: B%=1: C%=60: D%=2: E%=125: F%=36: CALL clboledpagewrite(A%,B%,C%,D%,E%,F%,RESULT%)
461 IF RESULT% <> 0 THEN 900
470 A%=0: B%=1: C%=60: D%=2: E%=126: F%=66: CALL clboledpagewrite(A%,B%,C%,D%,E%,F%,RESULT%)
471 IF RESULT% <> 0 THEN 900
480 A%=0: B%=1: C%=60: D%=2: E%=127: F%=129: CALL clboledpagewrite(A%,B%,C%,D%,E%,F%,RESULT%)
481 IF RESULT% <> 0 THEN 900
490 A%=0: B%=1: C%=60: D%=7: E%=127: F%=165: CALL clboledpagewrite(A%,B%,C%,D%,E%,F%,RESULT%)
491 IF RESULT% <> 0 THEN 900
600 STATUS%=0: CALL clbbusreport(STATUS%)
610 END
900 STATUS%=1: CALL clbbusreport(STATUS%)
910 END
