/* SPDX-License-Identifier: MIT */
#include <stdio.h>
#include <crisp/uno_kit_servo.h>

/* Build with the native kit startup. Signal on D9, rated external servo
 * supply and common ground. Serial monitor 9600 baud. */
int crisp_avr_program(void)
{
    int status = clsg90attach(9, 1100, 1900);
    if (!status) status = clsg90wait(120);
    if (!status) status = clsg90angle(45);
    if (!status) status = clsg90wait(120);
    if (!status) status = clsg90pulse(1700);
    if (!status) status = clsg90wait(160);
    if (!status) printf("Servo pulse %d\n", clsg90read());
    clsg90detach();
    if (!status) status = clsg90wait(60);
    if (!status) puts("Servo stopped");
    else printf("Servo error %d\n", status);
    return status != 0;
}
