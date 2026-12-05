/* SPDX-License-Identifier: MIT */
#include <crisp/sort.h>
#include <stdio.h>

static cl_i16 values[] = {42, 32767, 0, -32767 - 1, -1, 32767, -7};

int main(void)
{
    static const char hex[] = "0123456789abcdef";
    int i;

#ifdef WITH_SORT
    if (cl_sort_i16(values, 7, 1, 6) != CL_OK)
        return 1;
#endif
    for (i = 0; i < 7; ++i) {
        cl_u16 word = (cl_u16)values[i];
        putchar(hex[word >> 12]);
        putchar(hex[(word >> 8) & 15]);
        putchar(hex[(word >> 4) & 15]);
        putchar(hex[word & 15]);
    }
    putchar('\n');
    return 0;
}
