60400 REM Restricted BBCSDL source provider. SPDX-License-Identifier: MIT
60410 DEF FNclhexpair(high,low)
60420 LOCAL h%,l%
60430 h%=FNclhexdigit(high):l%=FNclhexdigit(low)
60440 IF h%<0 OR l%<0 THEN =-1
60450 =h%*16+l%
60460 DEF FNclhexdigit(code)
60465 IF code<0 OR code>255 THEN =-1
60470 IF code<>INT(code) THEN =-1
60480 IF code>=48 AND code<=57 THEN =code-48
60490 IF code>=65 AND code<=70 THEN =code-55
60500 IF code>=97 AND code<=102 THEN =code-87
60510 =-1
