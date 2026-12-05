REM SPDX-License-Identifier: MIT
DEF FNclcrc16(state,octet)
LOCAL c%,bit%
IF state<0 OR state>65535 OR octet<0 OR octet>255 THEN =-1
IF state<>INT(state) OR octet<>INT(octet) THEN =-1
c%=state EOR (octet*256)
FOR bit%=1 TO 8
  IF (c% AND 32768) THEN
    c%=((c%*2) AND 65535) EOR 4129
  ELSE
    c%=(c%*2) AND 65535
  ENDIF
NEXT
=c%
