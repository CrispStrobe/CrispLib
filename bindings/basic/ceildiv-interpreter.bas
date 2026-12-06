54400 REM Bounded ceiling division. SPDX-License-Identifier: MIT
54410 DEF FNclceildiv(n,d)
54420 LOCAL result%
54430 IF n<0 OR n>32767 OR d<1 OR d>32767 THEN =-1
54440 IF n<>INT(n) OR d<>INT(d) THEN =-1
54450 SYS "cl_basic_sys_ceildiv",INT(n),INT(d) TO result%
54460 =result%
