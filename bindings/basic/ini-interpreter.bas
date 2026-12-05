57000 REM CrispLib INI lookup. SPDX-License-Identifier: MIT
57010 DEF FNcliniput(i,b)
57020 LOCAL a%,v%,r%:PROCclinistart
57030 a%=FNcliniarg(i):v%=FNcliniarg(b)
57040 SYS "cl_basic_sys_ini",1,a%,v% TO r%
57050 =r%
57060 DEF FNclinifield(c,f)
57070 LOCAL a%,v%,r%:PROCclinistart
57080 a%=FNcliniarg(c):v%=FNcliniarg(f)
57090 SYS "cl_basic_sys_ini",0,a%,v% TO r%
57100 =r%
57110 DEF FNcliniarg(x)
57120 IF x< -1 OR x>255 OR x<>INT(x) THEN =257
57130 =x+1
57140 DEF PROCclinistart
57150 clinistarted%=clinistarted%
57160 IF clinistarted%=0 THEN SYS "cl_basic_sys_ini",2,0,0:clinistarted%=1
57170 ENDPROC
