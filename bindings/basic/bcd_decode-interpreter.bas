57000 REM Packed BCD byte to decimal, or -1 for invalid input. SPDX-License-Identifier: MIT
57010 DEF FNclbcddecode(value)
57020 LOCAL decoded%
57030 IF value<0 OR value>255 THEN =-1
57040 IF value<>INT(value) THEN =-1
57050 SYS "cl_basic_sys_bcd_decode",INT(value) TO decoded%
57060 =decoded%
