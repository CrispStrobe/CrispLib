/* SPDX-License-Identifier: MIT */
#include <stdio.h>

void clgpioreport(int phase)
{
    static const char *const messages[] = {
        "GPIO OK", "GPIO ERROR", "PRESS", "PRESSED", "RELEASE", "RELEASED"
    };
    puts(phase >= 0 && phase < 6 ? messages[phase] : messages[1]);
}
