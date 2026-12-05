62000 REM Sort cldata%([clfirst%,cllimit%)), logical count cln%. SPDX-License-Identifier: MIT
62010 clstatus%=1
62020 IF cln%<0 OR cln%>32767 THEN RETURN
62030 IF clfirst%<0 OR cllimit%<clfirst% OR cllimit%>cln% THEN RETURN
62040 IF cln%-1>DIM(cldata%(),1) THEN RETURN
62050 cli%=clfirst%
62060 WHILE cli%<cllimit%
62070 clleft%=cldata%(cli%)
62080 IF clleft%< -32768 OR clleft%>32767 THEN RETURN
62090 cli%=cli%+1
62100 ENDWHILE
62110 cli%=clfirst%
62120 WHILE cli%<cllimit%-1
62130 cli%=cli%+1:clj%=cli%:clright%=cldata%(cli%):clshift%=1
62140 WHILE clj%>clfirst% AND clshift%<>0
62150 clleft%=cldata%(clj%-1):GOSUB 62400
62160 IF clshift%<>0 THEN cldata%(clj%)=clleft%:clj%=clj%-1
62170 ENDWHILE
62180 cldata%(clj%)=clright%
62190 ENDWHILE
62200 clstatus%=0:RETURN
