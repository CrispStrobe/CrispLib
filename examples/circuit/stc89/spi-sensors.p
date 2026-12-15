(* SPDX-License-Identifier: MIT *)
program workbench;
label 900, 999;
procedure clreport(status: integer); extern;
function ClMatrixSelect(a0, a1, a2: integer): integer; extern;
function ClMatrixBegin(a0: integer): integer; extern;
function ClMatrixRow(a0, a1: integer): integer; extern;
function ClAdcSelect(a0, a1, a2, a3: integer): integer; extern;
function ClAdcReadSingle(a0: integer): integer; extern;
function ClLightBegin(a0, a1, a2: integer): integer; extern;
function ClLightSample(a0, a1, a2: integer): integer; extern;
function ClLightHighByte: integer; extern;
function ClAngleRaw(a0, a1: integer): integer; extern;
function ClOledPageBegin(a0, a1, a2: integer): integer; extern;
function ClOledPageWrite(a0, a1, a2, a3, a4, a5: integer): integer; extern;
begin
  if ClMatrixSelect(2, 3, 5) <> 0 then goto 900;
  if ClMatrixBegin(7) <> 0 then goto 900;
  if ClMatrixRow(0, 129) <> 0 then goto 900;
  if ClMatrixRow(7, 129) <> 0 then goto 900;
  if ClAdcSelect(2, 3, 0, 4) <> 0 then goto 900;
  if ClAdcReadSingle(0) <> 512 then goto 900;
  if ClLightBegin(6, 7, 92) <> 0 then goto 900;
  if ClLightSample(6, 7, 92) <> 0 then goto 900;
  if ClLightHighByte <> 156 then goto 900;
  if ClAngleRaw(6, 7) <> 3072 then goto 900;
  if ClOledPageBegin(6, 7, 60) <> 0 then goto 900;
  if ClOledPageWrite(6, 7, 60, 7, 127, 165) <> 0 then goto 900;
  clreport(0); goto 999;
900: clreport(1);
999:
end.
