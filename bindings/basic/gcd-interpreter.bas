54900 REM Greatest common divisor of two nonnegative integers. SPDX-License-Identifier: MIT
54910 DEF FNclgcd(a,b)
54920 LOCAL g%
54930 IF a<0 OR a>32767 OR b<0 OR b>32767 THEN =-1
54940 IF a<>INT(a) OR b<>INT(b) THEN =-1
54950 SYS "cl_basic_sys_gcd",INT(a),INT(b) TO g%
54960 =g%
