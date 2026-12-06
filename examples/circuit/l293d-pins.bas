REM SPDX-License-Identifier: MIT
REM Raspberry Pi Pico: GP9/GP4/GP5. GP13 signals completion.
REM Append bindings/basic/gpio-motor.bas before compiling.
PROCpinMode(9, "output")
PROCdigitalWrite(9, 0)
PROCpinMode(4, "output")
PROCpinMode(5, "output")
PROCclmotor(9, 4, 5, 1)
PROCdelay(200)
PROCclmotor(9, 4, 5, 0)
PROCdelay(20)
PROCclmotor(9, 4, 5, 2)
PROCdelay(220)
PROCclmotor(9, 4, 5, 3)
PROCdelay(80)
PROCclmotor(9, 4, 5, 0)
PROCpinMode(13, "output")
PROCdigitalWrite(13, 1)
END
