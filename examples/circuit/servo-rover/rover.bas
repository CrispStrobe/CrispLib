REM USE CRISPLIB servo
REM Native CrispBASIC, Raspberry Pi Pico, GP16 and GP17
leftstop% = 1500
rightstop% = 1500
status% = FNCircuitServoPairUs(16, 17, leftstop%, rightstop%, 25)
FOR side% = 1 TO 4
  IF status% = 0 THEN status% = FNCircuitServoPairUs(16, 17, leftstop% + 200, rightstop% - 200, 50)
  IF status% = 0 THEN status% = FNCircuitServoPairUs(16, 17, leftstop%, rightstop%, 10)
  IF status% = 0 THEN status% = FNCircuitServoPairUs(16, 17, leftstop% + 150, rightstop% + 150, 25)
  IF status% = 0 THEN status% = FNCircuitServoPairUs(16, 17, leftstop%, rightstop%, 10)
NEXT
stopped% = FNCircuitServoPairUs(16, 17, leftstop%, rightstop%, 25)
IF status% < 0 OR stopped% < 0 THEN PRINT "SERVO FRAME FAILED"
END
