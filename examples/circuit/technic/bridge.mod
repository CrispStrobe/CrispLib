MODULE TechnicFrame;
FROM InOut IMPORT Write, WriteString, WriteLn;
VAR i: CARDINAL;
    axes: ARRAY [0..3] OF INTEGER;
BEGIN
  axes[0] := 3;
  FOR i := 1 TO 3 DO axes[i] := 0 END;
  WriteString("TD");
  FOR i := 0 TO 3 DO Write(CHR(ORD('A') + VAL(CARDINAL, axes[i] + 7))) END;
  WriteLn
END TechnicFrame.
