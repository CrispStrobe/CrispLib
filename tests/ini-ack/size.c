/* SPDX-License-Identifier: MIT */
#include <crisp/ini.h>
#include <stdio.h>

int main(void)
{
    int output = '0';
#ifdef WITH_INI
    static const unsigned char request[] = "\nx\nx=7";
    if (cl_ini_field(request, sizeof(request) - 1, 1, -1) != 1)
        return 1;
    output = cl_ini_field(request, sizeof(request) - 1, 1, 0);
#endif
    putchar(output);
    putchar('\n');
    return 0;
}
