REM SPDX-License-Identifier: MIT
DEF FNclpwmon(period%, duty%)
IF period% < 1 OR period% > 32767 THEN =-1
IF duty% < 0 OR duty% > 100 THEN =-1
=(period% DIV 100) * duty% + ((period% MOD 100) * duty% + 50) DIV 100

DEF PROCclpwm(pin%, duty%, period%, cycles%)
LOCAL high%, low%, cycle%
high% = FNclpwmon(period%, duty%)
IF high% < 0 THEN ERROR 100, "Invalid PWM period or duty"
IF cycles% < 1 OR cycles% > 32767 DIV period% THEN ERROR 100, "Invalid PWM run length"
low% = period% - high%
IF high% = 0 THEN
    PROCdigitalWrite(pin%, 0)
    PROCdelay(period% * cycles%)
ELSE
    IF low% = 0 THEN
        PROCdigitalWrite(pin%, 1)
        PROCdelay(period% * cycles%)
        PROCdigitalWrite(pin%, 0)
    ELSE
        FOR cycle% = 1 TO cycles%
            PROCdigitalWrite(pin%, 1)
            PROCdelay(high%)
            PROCdigitalWrite(pin%, 0)
            PROCdelay(low%)
        NEXT cycle%
    ENDIF
ENDIF
ENDPROC
