5 REM SPDX-License-Identifier: MIT
10 REM PA0 is SCL, PA1 is SDA. Save ten bytes from offset 7 across three EEPROM pages.
15 A% = 1
20 B% = 0
25 C% = 80
30 CALL clbeepromselect(A%, B%, C%, RESULT%)
35 IF RESULT% <> -1 THEN 900
40 A% = 0
45 B% = 1
50 C% = 80
55 CALL clbeepromselect(A%, B%, C%, RESULT%)
60 IF RESULT% <> 0 THEN 900
65 A% = 0
70 B% = 91
75 CALL clbeepromput(A%, B%, RESULT%)
80 IF RESULT% <> 0 THEN 900
85 A% = 1
90 B% = 166
95 CALL clbeepromput(A%, B%, RESULT%)
100 IF RESULT% <> 0 THEN 900
105 A% = 2
110 B% = 0
115 CALL clbeepromput(A%, B%, RESULT%)
120 IF RESULT% <> 0 THEN 900
125 A% = 3
130 B% = 1
135 CALL clbeepromput(A%, B%, RESULT%)
140 IF RESULT% <> 0 THEN 900
145 A% = 4
150 B% = 2
155 CALL clbeepromput(A%, B%, RESULT%)
160 IF RESULT% <> 0 THEN 900
165 A% = 5
170 B% = 3
175 CALL clbeepromput(A%, B%, RESULT%)
180 IF RESULT% <> 0 THEN 900
185 A% = 6
190 B% = 4
195 CALL clbeepromput(A%, B%, RESULT%)
200 IF RESULT% <> 0 THEN 900
205 A% = 7
210 B% = 5
215 CALL clbeepromput(A%, B%, RESULT%)
220 IF RESULT% <> 0 THEN 900
225 A% = 8
230 B% = 6
235 CALL clbeepromput(A%, B%, RESULT%)
240 IF RESULT% <> 0 THEN 900
245 A% = 9
250 B% = 195
255 CALL clbeepromput(A%, B%, RESULT%)
260 IF RESULT% <> 0 THEN 900
265 A% = 7
270 B% = 10
275 CALL clbeepromsave(A%, B%, RESULT%)
280 IF RESULT% <> 0 THEN 900
285 CALL clbeeprombytescompleted(RESULT%)
290 IF RESULT% <> 10 THEN 900
295 A% = 1
300 B% = 0
305 CALL clbeepromput(A%, B%, RESULT%)
310 IF RESULT% <> 0 THEN 900
315 A% = 7
320 B% = 10
325 CALL clbeepromload(A%, B%, RESULT%)
330 IF RESULT% <> 0 THEN 900
335 CALL clbeeprombytescompleted(RESULT%)
340 IF RESULT% <> 10 THEN 900
345 A% = 0
350 CALL clbeepromget(A%, RESULT%)
355 IF RESULT% <> 91 THEN 900
360 A% = 1
365 CALL clbeepromget(A%, RESULT%)
370 IF RESULT% <> 166 THEN 900
375 A% = 2
380 CALL clbeepromget(A%, RESULT%)
385 IF RESULT% <> 0 THEN 900
390 A% = 3
395 CALL clbeepromget(A%, RESULT%)
400 IF RESULT% <> 1 THEN 900
405 A% = 4
410 CALL clbeepromget(A%, RESULT%)
415 IF RESULT% <> 2 THEN 900
420 A% = 5
425 CALL clbeepromget(A%, RESULT%)
430 IF RESULT% <> 3 THEN 900
435 A% = 6
440 CALL clbeepromget(A%, RESULT%)
445 IF RESULT% <> 4 THEN 900
450 A% = 7
455 CALL clbeepromget(A%, RESULT%)
460 IF RESULT% <> 5 THEN 900
465 A% = 8
470 CALL clbeepromget(A%, RESULT%)
475 IF RESULT% <> 6 THEN 900
480 A% = 9
485 CALL clbeepromget(A%, RESULT%)
490 IF RESULT% <> 195 THEN 900
495 A% = 0
500 B% = 1
505 C% = 82
510 CALL clbeepromselect(A%, B%, C%, RESULT%)
515 IF RESULT% <> 0 THEN 900
520 A% = 7
525 B% = 1
530 CALL clbeepromload(A%, B%, RESULT%)
535 IF RESULT% <> -3 THEN 900
540 CALL clbeeprombytescompleted(RESULT%)
545 IF RESULT% <> 0 THEN 900
550 A% = 1
555 CALL clbeepromget(A%, RESULT%)
560 IF RESULT% <> 166 THEN 900
565 R%=0: CALL clbreport(R%)
570 END
900 ERR%=1
910 CALL clbreport(ERR%)
920 END
950 DATA 0
