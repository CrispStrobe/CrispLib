/* SPDX-License-Identifier: MIT */
#include <stdio.h>

void sensorreport(int status)
{
    if (status >= -9 && status <= -7)
        printf("SENSOR FAULT %d\n", status);
    else
        puts(status ? "SENSOR ERROR" : "SENSOR OK");
}
