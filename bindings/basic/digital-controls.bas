REM SPDX-License-Identifier: MIT
DEF FNcldigital(operation%, a%, b%, c%)
LOCAL bitMask%, stable%, candidate%, count%, previous%, nextKey%
CASE operation% OF
WHEN 0, 1
    IF a% < 0 OR a% > 255 OR b% < 0 OR b% > 7 OR c% < 0 OR c% > 1 THEN =-1
    bitMask%=2^b%
    IF operation%=0 THEN =FNcldigitalbit(a%, bitMask%, c%)
    IF c% THEN =a% OR bitMask%
    =a% AND (255-bitMask%)
WHEN 2
    IF a% < 0 OR a% > 255 OR b% < 0 OR b% > 255 OR c% < 0 OR c% > 255 THEN =-1
    =(a% AND (255-b%)) OR (c% AND b%)
WHEN 3
    IF a% < 0 OR a% > 509 OR b% OR c% THEN =-1
    =a% MOD 2
WHEN 4
    IF a% < 0 OR a% > 509 OR b% < 0 OR b% > 509 OR c% THEN =-1
    previous%=a% MOD 2
    stable%=b% MOD 2
    IF stable%=previous% THEN =0
    =2-stable%
WHEN 5
    IF c% < 1 OR c% > 16 OR a% < 0 OR a% >= c%*289 THEN =-1
    IF b% < 0 OR b%=1 OR b% > 18 THEN =-1
    stable%=a% MOD 17
    nextKey%=b%-2
    IF b%=0 OR nextKey%=stable% THEN =stable%
    candidate%=(a% DIV 17) MOD 17
    count%=1
    IF candidate%=nextKey% THEN count%=a% DIV 289+1
    IF count%=c% THEN =nextKey%
    =stable%+nextKey%*17+count%*289
WHEN 6
    IF a% < 0 OR a% >= 4624 OR b% OR c% THEN =-1
    =a% MOD 17
WHEN 7, 8
    IF a% < 0 OR a% >= 4624 OR b% < 0 OR b% >= 4624 OR c% THEN =-1
    previous%=a% MOD 17
    stable%=b% MOD 17
    IF previous%=stable% THEN =0
    IF operation%=7 THEN =stable%
    =previous%
WHEN 9
    IF a% < 0 OR a% > 16 OR b% OR c% THEN =-1
    IF a%=0 THEN =0
    =ASC(MID$("123A456B789C*0#D",a%,1))
ENDCASE
=-1

DEF FNcldigitalbit(port%, mask%, unused%)
IF unused% THEN =-1
IF port% AND mask% THEN =1
=0
