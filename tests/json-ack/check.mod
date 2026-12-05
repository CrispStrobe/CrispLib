(* SPDX-License-Identifier: MIT *)
MODULE check;
FROM CrispJSON IMPORT Text, cljsontokens, cljsontokenfield;
FROM InOut IMPORT WriteString, WriteLn;
VAR src: Text; ok: BOOLEAN; first, limit: INTEGER;
PROCEDURE Probe(n, capacity, expected: INTEGER);
VAR result: INTEGER;
BEGIN
  result := 99;
  cljsontokens(src, n, capacity, result);
  IF result # expected THEN ok := FALSE END
END Probe;
PROCEDURE TokenField(n, index, field: INTEGER): INTEGER;
VAR result: INTEGER;
BEGIN
  result := 99;
  cljsontokenfield(src, n, index, field, result);
  RETURN result
END TokenField;
BEGIN
  ok := TRUE;
  src[0] := '['; src[1] := '['; src[2] := '"'; src[3] := 'a';
  src[4] := 'b'; src[5] := '"'; src[6] := ']'; src[7] := ']';
  first := TokenField(8, 2, 1); limit := TokenField(8, 2, 2);
  IF (first # 3) OR (limit # 5) THEN ok := FALSE
  ELSIF (src[first] # 'a') OR (src[limit-1] # 'b') THEN ok := FALSE END;
  IF (TokenField(8, 2, 0) # 3) OR (TokenField(8, 2, 3) # 0)
     OR (TokenField(8, 1, 3) # 1) OR (TokenField(8, 3, 0) # -4)
     OR (TokenField(8, -1, 0) # -4) OR (TokenField(8, 0, 4) # -4)
     OR (TokenField(1, 0, 0) # -2) THEN ok := FALSE END;
  src[1] := '}';
  IF TokenField(2, 0, 0) # -1 THEN ok := FALSE END;
  Probe(-1, 0, -4); Probe(128, 0, -4);
  (* SHARED CASES *)
  IF ok THEN WriteString('JSON OK') ELSE WriteString('JSON FAILED') END; WriteLn
END check.
