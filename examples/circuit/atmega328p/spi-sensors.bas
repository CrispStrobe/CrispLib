10 REM SPDX-License-Identifier: MIT
20 step% = 2
21 IF FNclcircuit(25,0,1,0,0) <> -1 THEN GOTO 600
30 step% = 3
31 IF FNclcircuit(22,13,11,11,127) <> -1 THEN GOTO 600
40 step% = 4
41 IF FNclcircuit(22,13,11,19,127) <> -1 THEN GOTO 600
50 step% = 5
51 IF FNclcircuit(22,13,11,10,127) <> 0 THEN GOTO 600
60 step% = 6
61 IF FNclcircuit(25,0,1,0,0) <> -1 THEN GOTO 600
70 step% = 7
71 IF FNclcircuit(23,16,0,0,0) <> -1 THEN GOTO 600
80 step% = 8
81 IF FNclcircuit(23,7,0,0,0) <> 0 THEN GOTO 600
90 step% = 9
91 IF FNclcircuit(24,11,8,0,0) <> -1 THEN GOTO 600
100 step% = 10
101 IF FNclcircuit(24,15,1,0,0) <> 0 THEN GOTO 600
110 step% = 11
111 IF FNclcircuit(24,15,0,0,0) <> 0 THEN GOTO 600
120 step% = 12
121 IF FNclcircuit(24,1,129,0,0) <> 0 THEN GOTO 600
130 step% = 13
131 IF FNclcircuit(24,2,66,0,0) <> 0 THEN GOTO 600
140 step% = 14
141 IF FNclcircuit(24,3,36,0,0) <> 0 THEN GOTO 600
150 step% = 15
151 IF FNclcircuit(24,4,24,0,0) <> 0 THEN GOTO 600
160 step% = 16
161 IF FNclcircuit(24,5,24,0,0) <> 0 THEN GOTO 600
170 step% = 17
171 IF FNclcircuit(24,6,36,0,0) <> 0 THEN GOTO 600
180 step% = 18
181 IF FNclcircuit(24,7,66,0,0) <> 0 THEN GOTO 600
190 step% = 19
191 IF FNclcircuit(24,8,129,0,0) <> 0 THEN GOTO 600
200 step% = 20
201 IF FNclcircuit(22,13,11,9,12) <> 0 THEN GOTO 600
210 step% = 21
211 IF FNclcircuit(25,8,1,0,0) <> -1 THEN GOTO 600
220 step% = 22
221 IF FNclcircuit(25,0,1,0,0) <> 512 THEN GOTO 600
230 step% = 23
231 IF FNclcircuit(25,1,1,0,0) <> 0 THEN GOTO 600
240 step% = 24
241 IF FNclcircuit(25,2,1,0,0) <> 1023 THEN GOTO 600
250 step% = 25
251 IF FNclcircuit(25,3,1,0,0) <> 767 THEN GOTO 600
260 step% = 26
261 IF FNclcircuit(25,7,1,0,0) <> 1023 THEN GOTO 600
270 step% = 27
271 IF FNclcircuit(25,0,0,0,0) <> 512 THEN GOTO 600
280 step% = 28
281 IF FNclcircuit(25,1,0,0,0) <> 0 THEN GOTO 600
290 step% = 29
291 IF FNclcircuit(28,0,0,0,0) <> -1 THEN GOTO 600
300 step% = 30
301 IF FNclcircuit(26,19,18,35,0) <> -3 THEN GOTO 600
310 step% = 31
311 IF FNclcircuit(26,19,18,92,0) <> 0 THEN GOTO 600
320 step% = 32
321 IF FNclcircuit(27,19,18,92,0) <> 0 THEN GOTO 600
330 step% = 33
331 IF FNclcircuit(28,0,0,0,0) <> 64 THEN GOTO 600
340 step% = 34
341 IF FNclcircuit(28,1,0,0,0) <> 156 THEN GOTO 600
350 step% = 35
351 IF FNclcircuit(27,19,18,35,0) <> -3 THEN GOTO 600
360 step% = 36
361 IF FNclcircuit(28,0,0,0,0) <> -1 THEN GOTO 600
370 step% = 37
371 IF FNclcircuit(29,19,18,5,0) <> -1 THEN GOTO 600
380 step% = 38
381 IF FNclcircuit(29,19,18,0,0) <> 3072 THEN GOTO 600
390 step% = 39
391 IF FNclcircuit(29,19,18,1,0) <> 3072 THEN GOTO 600
400 step% = 40
401 IF FNclcircuit(29,19,18,2,0) <> 32 THEN GOTO 600
410 step% = 41
411 IF FNclcircuit(29,19,18,3,0) <> 128 THEN GOTO 600
420 step% = 42
421 IF FNclcircuit(29,19,18,4,0) <> 3000 THEN GOTO 600
430 step% = 43
431 IF FNclcircuit(30,19,18,61,0) <> -3 THEN GOTO 600
440 step% = 44
441 IF FNclcircuit(30,19,18,60,0) <> 0 THEN GOTO 600
450 step% = 45
451 IF FNclcircuit(31,2450,60,1024,17) <> -1 THEN GOTO 600
460 step% = 46
461 IF FNclcircuit(31,2450,60,380,24) <> 0 THEN GOTO 600
470 step% = 47
471 IF FNclcircuit(31,2450,60,381,36) <> 0 THEN GOTO 600
480 step% = 48
481 IF FNclcircuit(31,2450,60,382,66) <> 0 THEN GOTO 600
490 step% = 49
491 IF FNclcircuit(31,2450,60,383,129) <> 0 THEN GOTO 600
500 step% = 50
501 IF FNclcircuit(31,2450,60,1023,165) <> 0 THEN GOTO 600
550 PRINT "BUS OK"
560 END
600 PRINT "BUS ERROR STEP ";step%
610 END
