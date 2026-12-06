54000 REM CrispLib lowercase hexadecimal encoding. SPDX-License-Identifier: MIT
54010 DEF FNclhexeput(i,b)
54020 LOCAL a%,v%,r%:PROCclhexestart
54030 a%=FNclhexearg(i):v%=FNclhexearg(b)
54040 SYS "cl_basic_sys_hex_encode",1,a%,v% TO r%
54050 =r%
54060 DEF FNclhexeread(c,f)
54070 LOCAL a%,v%,r%:PROCclhexestart
54080 a%=FNclhexearg(c):v%=FNclhexearg(f)
54090 SYS "cl_basic_sys_hex_encode",0,a%,v% TO r%
54100 =r%
54110 DEF FNclhexearg(x)
54120 IF x< -1 OR x>255 OR x<>INT(x) THEN =257
54130 =x+1
54140 DEF PROCclhexestart
54150 clhexestarted%=clhexestarted%
54160 IF clhexestarted%=0 THEN SYS "cl_basic_sys_hex_encode",2,0,0:clhexestarted%=1
54170 ENDPROC
