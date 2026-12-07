10 REM SPDX-License-Identifier: MIT
11 packed%=1
20 step%=2: result%=FNclcircuit(3, 23, 0, 0, 0)
21 IF result% <> -1 THEN GOTO 800
30 step%=3: result%=FNclcircuit(1, 13, 2, 0, 0)
31 IF result% <> -1 THEN GOTO 800
40 step%=4: result%=FNclcircuit(1, 13, 0, 0, 0)
41 IF result% <> 0 THEN GOTO 800
50 step%=5: result%=FNclcircuit(3, 13, 0, 0, 0)
51 IF result% <> 1 THEN GOTO 800
60 step%=6: result%=FNclcircuit(1, 11, 1, 0, 0)
61 IF result% <> 0 THEN GOTO 800
70 step%=7: result%=FNclcircuit(2, 11, 1, 0, 0)
71 IF result% <> 0 THEN GOTO 800
80 step%=8: result%=FNclcircuit(3, 11, 0, 0, 0)
81 IF result% <> 1 THEN GOTO 800
90 step%=9: result%=FNclcircuit(4, 20, 0, 0, 0)
91 IF result% <> 0 THEN GOTO 800
100 step%=10: result%=FNclcircuit(2, 11, 0, 0, 0)
101 IF result% <> 0 THEN GOTO 800
110 step%=11: result%=FNclcircuit(1, 12, 1, 0, 0)
111 IF result% <> 0 THEN GOTO 800
120 step%=12: result%=FNclcircuit(2, 12, 1, 0, 0)
121 IF result% <> 0 THEN GOTO 800
130 step%=13: result%=FNclcircuit(4, 30, 0, 0, 0)
131 IF result% <> 0 THEN GOTO 800
140 step%=14: sampled%=FNclcircuit(3,13,0,0,0)
141 IF sampled% <> 0 THEN GOTO 800
142 packed% = FNclcircuit(5,packed%,sampled%,3,0)
143 IF packed% <> 3 THEN GOTO 800
150 step%=15: result%=FNclcircuit(4, 20, 0, 0, 0)
151 IF result% <> 0 THEN GOTO 800
160 step%=16: sampled%=FNclcircuit(3,13,0,0,0)
161 IF sampled% <> 0 THEN GOTO 800
162 packed% = FNclcircuit(5,packed%,sampled%,3,0)
163 IF packed% <> 5 THEN GOTO 800
170 step%=17: result%=FNclcircuit(4, 20, 0, 0, 0)
171 IF result% <> 0 THEN GOTO 800
180 step%=18: sampled%=FNclcircuit(3,13,0,0,0)
181 IF sampled% <> 0 THEN GOTO 800
182 packed% = FNclcircuit(5,packed%,sampled%,3,0)
183 IF packed% <> 0 THEN GOTO 800
190 step%=19: result%=FNclcircuit(2, 12, 0, 0, 0)
191 IF result% <> 0 THEN GOTO 800
200 step%=20: result%=FNclcircuit(4, 30, 0, 0, 0)
201 IF result% <> 0 THEN GOTO 800
210 step%=21: sampled%=FNclcircuit(3,13,0,0,0)
211 IF sampled% <> 1 THEN GOTO 800
212 packed% = FNclcircuit(5,packed%,sampled%,3,0)
213 IF packed% <> 2 THEN GOTO 800
220 step%=22: result%=FNclcircuit(4, 20, 0, 0, 0)
221 IF result% <> 0 THEN GOTO 800
230 step%=23: sampled%=FNclcircuit(3,13,0,0,0)
231 IF sampled% <> 1 THEN GOTO 800
232 packed% = FNclcircuit(5,packed%,sampled%,3,0)
233 IF packed% <> 4 THEN GOTO 800
240 step%=24: result%=FNclcircuit(4, 20, 0, 0, 0)
241 IF result% <> 0 THEN GOTO 800
250 step%=25: sampled%=FNclcircuit(3,13,0,0,0)
251 IF sampled% <> 1 THEN GOTO 800
252 packed% = FNclcircuit(5,packed%,sampled%,3,0)
253 IF packed% <> 1 THEN GOTO 800
260 step%=26: result%=FNclcircuit(6, 13, 25, 80, 3)
261 IF result% <> -1 THEN GOTO 800
270 step%=27: result%=FNclcircuit(6, 11, 25, 80, 3)
271 IF result% <> 0 THEN GOTO 800
280 step%=28: result%=FNclcircuit(6, 11, 0, 20, 1)
281 IF result% <> 0 THEN GOTO 800
290 step%=29: result%=FNclcircuit(6, 11, 100, 20, 2)
291 IF result% <> 0 THEN GOTO 800
300 step%=30: result%=FNclcircuit(3, 11, 0, 0, 0)
301 IF result% <> 0 THEN GOTO 800
310 step%=31: result%=FNclcircuit(7, 10, 9, 8, 1)
311 IF result% <> -1 THEN GOTO 800
320 step%=32: result%=FNclcircuit(1, 10, 1, 0, 0)
321 IF result% <> 0 THEN GOTO 800
330 step%=33: result%=FNclcircuit(1, 9, 1, 0, 0)
331 IF result% <> 0 THEN GOTO 800
340 step%=34: result%=FNclcircuit(1, 8, 1, 0, 0)
341 IF result% <> 0 THEN GOTO 800
350 step%=35: result%=FNclcircuit(7, 10, 9, 9, 1)
351 IF result% <> -1 THEN GOTO 800
360 step%=36: result%=FNclcircuit(7, 10, 9, 8, 1)
361 IF result% <> 0 THEN GOTO 800
370 step%=37: result%=FNclcircuit(7, 10, 9, 8, 4)
371 IF result% <> -1 THEN GOTO 800
380 step%=38: result%=FNclcircuit(4, 200, 0, 0, 0)
381 IF result% <> 0 THEN GOTO 800
390 step%=39: result%=FNclcircuit(7, 10, 9, 8, 0)
391 IF result% <> 0 THEN GOTO 800
400 step%=40: result%=FNclcircuit(4, 20, 0, 0, 0)
401 IF result% <> 0 THEN GOTO 800
410 step%=41: result%=FNclcircuit(7, 10, 9, 8, 2)
411 IF result% <> 0 THEN GOTO 800
420 step%=42: result%=FNclcircuit(4, 220, 0, 0, 0)
421 IF result% <> 0 THEN GOTO 800
430 step%=43: result%=FNclcircuit(7, 10, 9, 8, 3)
431 IF result% <> 0 THEN GOTO 800
440 step%=44: result%=FNclcircuit(4, 80, 0, 0, 0)
441 IF result% <> 0 THEN GOTO 800
450 step%=45: result%=FNclcircuit(7, 10, 9, 8, 0)
451 IF result% <> 0 THEN GOTO 800
460 step%=46: result%=FNclcircuit(3, 10, 0, 0, 0)
461 IF result% <> 0 THEN GOTO 800
650 PRINT "VIA OK"
660 END
800 release%=FNclcircuit(7,10,9,8,0)
810 PRINT "VIA ERROR ";step%;result%
820 END
