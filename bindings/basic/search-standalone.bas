64500 REM BBC BASIC source provider. SPDX-License-Identifier: MIT
64510 clmid%=cllo%+(clhi%-cllo%) DIV 2:RETURN
64600 IF clsample%<clkey% THEN cllo%=clmid%+1 ELSE clhi%=clmid%
64610 RETURN
