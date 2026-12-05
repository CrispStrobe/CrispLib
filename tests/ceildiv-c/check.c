/* SPDX-License-Identifier: MIT */
#include <crisp/ceildiv.h>
#include <limits.h>
#include <stdio.h>

int main(void)
{
    int blocks = cl_ceildiv(32767, 128);
    if (blocks != 256 || cl_ceildiv(blocks, 16) != 16 ||
        cl_ceildiv(INT_MIN, 1) != -1 || cl_ceildiv(0, 0) != -1)
        return 1;
#if INT_MAX > 32767
    if (cl_ceildiv(INT_MAX, 1) != -1 || cl_ceildiv(0, INT_MAX) != -1)
        return 1;
#endif
    puts("CEILDIV OK");
    return 0;
}
