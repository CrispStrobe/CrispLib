REM SPDX-License-Identifier: MIT
DEF FNclshift595(serialdata%, shiftclock%, latchpin%, octet%)
LOCAL mask%
IF serialdata% = shiftclock% OR serialdata% = latchpin% OR shiftclock% = latchpin% THEN =-1
PROCpinMode(shiftclock%, "output")
PROCdigitalWrite(shiftclock%, 0)
PROCpinMode(latchpin%, "output")
PROCdigitalWrite(latchpin%, 0)
PROCpinMode(serialdata%, "output")
mask%=128
REPEAT
  PROCdigitalWrite(serialdata%, (octet% AND mask%) DIV mask%)
  PROCdigitalWrite(shiftclock%, 1)
  PROCdigitalWrite(shiftclock%, 0)
  mask%=mask% DIV 2
UNTIL mask%=0
PROCdigitalWrite(latchpin%, 1)
PROCdigitalWrite(latchpin%, 0)
=0

DEF FNclshift165(serialdata%, shiftclock%, loadpin%)
LOCAL bitindex%, octet%, reading%
IF serialdata% = shiftclock% OR serialdata% = loadpin% OR shiftclock% = loadpin% THEN =-1
PROCpinMode(serialdata%, "input")
PROCpinMode(shiftclock%, "output")
PROCdigitalWrite(shiftclock%, 0)
PROCpinMode(loadpin%, "output")
PROCdigitalWrite(loadpin%, 0)
PROCdigitalWrite(loadpin%, 1)
octet%=0
FOR bitindex%=0 TO 7
  reading%=FNdigitalRead(serialdata%)
  IF reading% < 0 THEN =reading%
  octet%=2 * octet% + reading%
  IF bitindex% < 7 THEN
    PROCdigitalWrite(shiftclock%, 1)
    PROCdigitalWrite(shiftclock%, 0)
  ENDIF
NEXT bitindex%
=octet%

DEF FNclsegment595(serialdata%, shiftclock%, latchpin%, digit%)
=FNclsegment595draw(serialdata%, shiftclock%, latchpin%, digit%, 0)

DEF FNclsegment595draw(serialdata%, shiftclock%, latchpin%, digit%, point%)
LOCAL glyphs$
IF digit% < 0 OR digit% > 16 OR point% < 0 OR point% > 1 THEN =-1
glyphs$="?"+CHR$(6)+"[Ofm}"+CHR$(7)+CHR$(127)+"ow|9^yq"+CHR$(0)
=FNclshift595(serialdata%, shiftclock%, latchpin%, ASC(MID$(glyphs$, digit% + 1, 1)) + point%*128)

DEF FNclkeypad4(firstrow%, firstcolumn%)
LOCAL r%, c%, key%, reading%
IF firstrow% <= firstcolumn% + 3 AND firstcolumn% <= firstrow% + 3 THEN =-1
FOR r%=0 TO 3
  PROCpinMode(firstrow% + r%, "input")
NEXT r%
FOR c%=0 TO 3
  PROCpinMode(firstcolumn% + c%, "input-pullup")
NEXT c%
key%=0
FOR r%=0 TO 3
  PROCpinMode(firstrow% + r%, "output")
  PROCdigitalWrite(firstrow% + r%, 0)
  FOR c%=0 TO 3
    reading%=FNdigitalRead(firstcolumn% + c%)
    IF reading% = 0 THEN
      IF key%=0 THEN key%=r% * 4 + c% + 1 ELSE key%=-2
    ENDIF
  NEXT c%
  PROCpinMode(firstrow% + r%, "input")
NEXT r%
=key%
