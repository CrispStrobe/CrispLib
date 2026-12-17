REM SPDX-License-Identifier: MIT
REM Requires ssd1306.bas, oled-data.bas, and i2c-transfer.bas.
DEF FNcloledcanvasbegin(pins%, address%, controller%, offset%)
LOCAL status%, index%, commands$
clOledReady%=0
IF offset% < 0 OR offset% > 4 OR (controller%=0 AND offset%<>0) THEN =-1
IF address% <> &3C AND address% <> &3D THEN =-1
commands$=FNcloledinitbytes(controller%)
FOR index%=1 TO LEN(commands$) STEP 2
    status%=FNcli2cx(pins%, address%, 2, 0, 0, FNcloledhex(commands$, index%))
    IF status% THEN =status%
NEXT index%
IF clOledAllocated%=0 THEN DIM clOledFrame%(1023): clOledAllocated%=1
clOledPins%=pins%
clOledAddress%=address%
clOledOffset%=offset%
clOledReady%=-1
=FNcloledfill(0)

DEF FNcloledfill(ink%)
LOCAL index%
IF NOT clOledReady% OR ink% < 0 OR ink% > 1 THEN =-1
FOR index%=0 TO 1023
    clOledFrame%(index%)=ink%*255
NEXT index%
=0

DEF FNcloledpixel(x%, y%, ink%)
LOCAL index%, pixelMask%
IF NOT clOledReady% OR x% < 0 OR x% > 127 OR y% < 0 OR y% > 63 OR ink% < 0 OR ink% > 1 THEN =-1
index%=(y% DIV 8)*128+x%
pixelMask%=2^(y% MOD 8)
IF ink% THEN clOledFrame%(index%)=clOledFrame%(index%) OR pixelMask% ELSE clOledFrame%(index%)=clOledFrame%(index%) AND (255-pixelMask%)
=0

DEF FNcloledglyph(x%, y%, ink%, octet%)
LOCAL row%, col%, bits%, status%
IF NOT clOledReady% OR x% < 0 OR x% > 127 OR y% < 0 OR y% > 63 OR ink% < 0 OR ink% > 1 OR octet% < 0 OR octet% > 255 THEN =-1
IF octet% < 32 OR octet% > 126 THEN octet%=63
FOR row%=0 TO 7
    IF y%+row% < 64 THEN
        bits%=FNcloledglyphrow(octet%, row%)
        FOR col%=0 TO 7
            IF x%+col% < 128 AND bits% MOD 2 THEN status%=FNcloledpixel(x%+col%, y%+row%, ink%)
            bits%=bits% DIV 2
        NEXT col%
    ENDIF
NEXT row%
=0

DEF FNcloledtext(x%, y%, ink%, message$)
LOCAL letter%, status%
IF NOT clOledReady% OR x% < 0 OR x% > 127 OR y% < 0 OR y% > 63 OR ink% < 0 OR ink% > 1 THEN =-1
IF LEN(message$)=0 THEN =0
FOR letter%=1 TO LEN(message$)
    IF x% > 127 THEN =0
    status%=FNcloledglyph(x%, y%, ink%, ASC(MID$(message$, letter%, 1)))
    IF status% THEN =status%
    x%=x%+8
NEXT letter%
=0

DEF FNcloledshow
LOCAL page%, col%, status%
IF NOT clOledReady% THEN =-1
FOR page%=0 TO 7
    status%=FNcloledseek(clOledPins%, clOledAddress%, page%, clOledOffset%)
    IF status% THEN =status%
    FOR col%=0 TO 127
        status%=FNcli2cx(clOledPins%, clOledAddress%, 2, 0, &40, clOledFrame%(page%*128+col%))
        IF status% THEN =status%
    NEXT col%
NEXT page%
=0
