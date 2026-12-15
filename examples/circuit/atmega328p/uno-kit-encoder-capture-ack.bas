10 REM SPDX-License-Identifier: MIT
20 REM Encoder A/CLK D10, B/DT D11, switch D12, shared ground.
30 EDGES%=4: ENABLED%=1: T%=10
40 CALL clbencoderbegin(EDGES%,STATUS%)
50 IF STATUS% <> 0 THEN 70
60 CALL clbencodercapture(ENABLED%,STATUS%)
70 KIND%=82: CALL clbkitreport(KIND%,STATUS%,R%)
80 IF STATUS% <> 0 THEN 200
90 CALL clbencoderbutton(PREVIOUS%)
100 REM The interrupt captures detents while the main loop waits.
110 CALL clbkitwait(T%,R%)
120 CALL clbencoderpoll(R%)
130 IF R%=0 THEN 150
140 KIND%=69: CALL clbencoderposition(VALUE%): CALL clbkitreport(KIND%,VALUE%,R%)
150 CALL clbencoderbutton(VALUE%)
160 IF VALUE%=PREVIOUS% THEN 110
170 KIND%=83: CALL clbkitreport(KIND%,VALUE%,R%)
180 PREVIOUS%=VALUE%
190 GOTO 110
200 END
