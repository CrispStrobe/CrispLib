10 REM SPDX-License-Identifier: MIT
11 button% = 1
30 step% = 3
31 IF FNclcircuit(3,99,0,0,0) <> -1 THEN GOTO 800
40 step% = 4
41 IF FNclcircuit(1,0,1,0,0) <> -1 THEN GOTO 800
50 step% = 5
51 IF FNclcircuit(1,23,1,0,0) <> -1 THEN GOTO 800
60 step% = 6
61 IF FNclcircuit(1,2,3,0,0) <> -1 THEN GOTO 800
70 step% = 7
71 IF FNclcircuit(1,2,2,0,0) <> 0 THEN GOTO 800
80 step% = 8
81 IF FNclcircuit(2,2,1,0,0) <> -1 THEN GOTO 800
90 step% = 9
91 IF FNclcircuit(3,2,0,0,0) <> 1 THEN GOTO 800
100 step% = 10
101 IF FNclcircuit(1,13,1,0,0) <> 0 THEN GOTO 800
110 step% = 11
111 IF FNclcircuit(2,13,1,0,0) <> 0 THEN GOTO 800
120 step% = 12
121 IF FNclcircuit(3,13,0,0,0) <> 1 THEN GOTO 800
130 step% = 13
131 IF FNclcircuit(4,10,0,0,0) <> 0 THEN GOTO 800
140 step% = 14
141 IF FNclcircuit(2,13,0,0,0) <> 0 THEN GOTO 800
150 PRINT "PRESS"
160 step% = 16
161 IF FNclcircuit(4,4,0,0,0) <> 0 THEN GOTO 800
170 step% = 17
171 button% = FNclcircuit(5,button%,FNclcircuit(3,2,0,0,0),3,0)
172 IF button% <> 3 THEN GOTO 800
180 step% = 18
181 IF FNclcircuit(4,4,0,0,0) <> 0 THEN GOTO 800
190 step% = 19
191 button% = FNclcircuit(5,button%,FNclcircuit(3,2,0,0,0),3,0)
192 IF button% <> 1 THEN GOTO 800
200 step% = 20
201 IF FNclcircuit(4,4,0,0,0) <> 0 THEN GOTO 800
210 step% = 21
211 button% = FNclcircuit(5,button%,FNclcircuit(3,2,0,0,0),3,0)
212 IF button% <> 3 THEN GOTO 800
220 step% = 22
221 IF FNclcircuit(4,4,0,0,0) <> 0 THEN GOTO 800
230 step% = 23
231 button% = FNclcircuit(5,button%,FNclcircuit(3,2,0,0,0),3,0)
232 IF button% <> 5 THEN GOTO 800
240 step% = 24
241 IF FNclcircuit(4,4,0,0,0) <> 0 THEN GOTO 800
250 step% = 25
251 button% = FNclcircuit(5,button%,FNclcircuit(3,2,0,0,0),3,0)
252 IF button% <> 0 THEN GOTO 800
260 PRINT "RELEASE"
270 step% = 27
271 IF FNclcircuit(4,4,0,0,0) <> 0 THEN GOTO 800
280 step% = 28
281 button% = FNclcircuit(5,button%,FNclcircuit(3,2,0,0,0),3,0)
282 IF button% <> 2 THEN GOTO 800
290 step% = 29
291 IF FNclcircuit(4,4,0,0,0) <> 0 THEN GOTO 800
300 step% = 30
301 button% = FNclcircuit(5,button%,FNclcircuit(3,2,0,0,0),3,0)
302 IF button% <> 4 THEN GOTO 800
310 step% = 31
311 IF FNclcircuit(4,4,0,0,0) <> 0 THEN GOTO 800
320 step% = 32
321 button% = FNclcircuit(5,button%,FNclcircuit(3,2,0,0,0),3,0)
322 IF button% <> 1 THEN GOTO 800
330 PRINT "PWM"
340 step% = 34
341 IF FNclcircuit(6,2,25,20,1) <> -1 THEN GOTO 800
350 step% = 35
351 IF FNclcircuit(6,13,101,20,1) <> -1 THEN GOTO 800
360 step% = 36
361 IF FNclcircuit(6,13,25,0,1) <> -1 THEN GOTO 800
370 step% = 37
371 IF FNclcircuit(6,13,25,20,1639) <> -1 THEN GOTO 800
380 step% = 38
381 IF FNclcircuit(6,13,25,20,3) <> 0 THEN GOTO 800
390 step% = 39
391 IF FNclcircuit(6,13,0,20,1) <> 0 THEN GOTO 800
400 step% = 40
401 IF FNclcircuit(6,13,100,20,1) <> 0 THEN GOTO 800
410 step% = 41
411 IF FNclcircuit(3,13,0,0,0) <> 0 THEN GOTO 800
420 PRINT "MOTOR"
430 step% = 43
431 IF FNclcircuit(7,9,4,5,1) <> -1 THEN GOTO 800
440 step% = 44
441 IF FNclcircuit(1,9,1,0,0) <> 0 THEN GOTO 800
450 step% = 45
451 IF FNclcircuit(1,4,1,0,0) <> 0 THEN GOTO 800
460 step% = 46
461 IF FNclcircuit(1,5,1,0,0) <> 0 THEN GOTO 800
470 step% = 47
471 IF FNclcircuit(7,9,4,4,1) <> -1 THEN GOTO 800
480 step% = 48
481 IF FNclcircuit(7,9,4,5,1) <> 0 THEN GOTO 800
490 step% = 49
491 IF FNclcircuit(7,9,4,5,4) <> -1 THEN GOTO 800
500 step% = 50
501 IF FNclcircuit(4,200,0,0,0) <> 0 THEN GOTO 800
510 step% = 51
511 IF FNclcircuit(7,9,4,5,0) <> 0 THEN GOTO 800
520 step% = 52
521 IF FNclcircuit(4,20,0,0,0) <> 0 THEN GOTO 800
530 step% = 53
531 IF FNclcircuit(7,9,4,5,2) <> 0 THEN GOTO 800
540 step% = 54
541 IF FNclcircuit(4,220,0,0,0) <> 0 THEN GOTO 800
550 step% = 55
551 IF FNclcircuit(7,9,4,5,3) <> 0 THEN GOTO 800
560 step% = 56
561 IF FNclcircuit(4,80,0,0,0) <> 0 THEN GOTO 800
570 step% = 57
571 IF FNclcircuit(7,9,4,5,0) <> 0 THEN GOTO 800
580 step% = 58
581 IF FNclcircuit(3,9,0,0,0) <> 0 THEN GOTO 800
590 PRINT "GPIO OK"
650 END
800 PRINT "GPIO ERROR STEP ";step%
810 END
