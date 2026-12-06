REM SPDX-License-Identifier: MIT
DEF FNclmotorlevels(command%)
IF command% = 0 THEN =0
IF command% = 1 THEN =6
IF command% = 2 THEN =5
IF command% = 3 THEN =4
=-1

DEF PROCclmotor(enable%, inA%, inB%, command%)
LOCAL levels%
IF enable% = inA% OR enable% = inB% OR inA% = inB% THEN ERROR 100, "Motor pins must be distinct"
levels% = FNclmotorlevels(command%)
IF levels% = -1 THEN ERROR 100, "Unknown motor command"
PROCdigitalWrite(enable%, 0)
PROCdigitalWrite(inA%, (levels% DIV 2) MOD 2)
PROCdigitalWrite(inB%, levels% MOD 2)
IF levels% >= 4 THEN PROCdigitalWrite(enable%, 1)
ENDPROC
