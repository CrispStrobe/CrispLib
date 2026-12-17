REM SPDX-License-Identifier: MIT
DEF FNcloledinit(pins%, address%)
LOCAL commands$, digits$, i%, status%, command%
digits$="0123456789ABCDEF"
IF address% <> &3C AND address% <> &3D THEN =-1
commands$="AED580A83FD300408D142002A0C0DA12817FD9F1DB40A4A6AF"
FOR i%=1 TO LEN(commands$) STEP 2
command%=(INSTR(digits$,MID$(commands$,i%,1))-1)*16+INSTR(digits$,MID$(commands$,i%+1,1))-1
status%=FNcli2cx(pins%, address%, 2, 0, 0, command%)
IF status% <> 0 THEN =status%
NEXT
=0
DEF FNcloledput(pins%, address%, page%, column%, octet%)
LOCAL status%
IF address% <> &3C AND address% <> &3D THEN =-1
IF page% < 0 OR page% > 7 OR column% < 0 OR column% > 127 OR octet% < 0 OR octet% > 255 THEN =-1
status%=FNcloledseek(pins%,address%,page%,column%)
IF status% THEN =status%
=FNcli2cx(pins%,address%,2,0,&40,octet%)

DEF FNcloledseek(pins%,address%,page%,column%)
LOCAL status%
status%=FNcli2cx(pins%,address%,2,0,0,&B0+page%)
IF status% <> 0 THEN =status%
status%=FNcli2cx(pins%,address%,2,0,0,column% MOD 16)
IF status% <> 0 THEN =status%
=FNcli2cx(pins%,address%,2,0,0,&10+column% DIV 16)
