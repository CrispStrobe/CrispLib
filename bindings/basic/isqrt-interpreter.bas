54800 REM Integer square root for 0..32767. SPDX-License-Identifier: MIT
54810 DEF FNclisqrt(value)
54820 LOCAL root%
54830 IF value<0 OR value>32767 THEN =-1
54840 IF value<>INT(value) THEN =-1
54850 SYS "cl_basic_sys_isqrt",INT(value) TO root%
54860 =root%
