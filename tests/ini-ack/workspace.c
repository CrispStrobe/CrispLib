/* SPDX-License-Identifier: MIT */
#include <crisp/ini.h>
#include <stdio.h>

#ifdef WITH_INI
#define TEN "xxxxxxxxxx"
static const unsigned char request[] =
    "\nx\nx=" TEN TEN TEN TEN TEN TEN TEN TEN TEN TEN TEN TEN "xx";
static unsigned char value[123];
#endif

int main(void)
{
#ifdef WITH_INI
    static const unsigned char bad[] = "\nx\nx=y\nbad";
    static const unsigned char missing[] = "[s]\nx\n";
    value[122] = '!';
    if (cl_ini_lookup(request, sizeof(request) - 1, value, 122) != 122 ||
        value[0] != 'x' || value[121] != 'x' || value[122] != '!' ||
        cl_ini_field(request, sizeof(request) - 1, 122, 121) != 'x' ||
        cl_ini_field(request, sizeof(request) - 1, 121, -1) != CL_INI_NO_SPACE ||
        cl_ini_field(bad, sizeof(bad) - 1, 1, -1) != CL_INI_INVALID ||
        cl_ini_field(missing, sizeof(missing) - 1, 1, -1) != CL_INI_MISSING)
        return 1;
#endif
    putchar('7');
    putchar('\n');
    return 0;
}
