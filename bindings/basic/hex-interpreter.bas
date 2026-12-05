60400 REM Native BBCSDL SYS. SPDX-License-Identifier: MIT
60410 DEF FNclhexpair(high,low)
60420 LOCAL h%,l%,r%
60430 IF high<0 OR high>255 OR low<0 OR low>255 THEN =-1
60440 IF high<>INT(high) OR low<>INT(low) THEN =-1
60450 h%=high:l%=low
60460 SYS "cl_basic_sys_hex_pair",h%,l% TO r%
60470 =r%
