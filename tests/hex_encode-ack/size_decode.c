/* SPDX-License-Identifier: MIT */
#include <crisp/hex.h>
#include <stdio.h>

int main(void)
{
    cl_u8 data[] = "00ff";
    cl_size count = 0;
#ifdef WITH_HEX
    if (cl_hex_decode(data, 4, data, 2, &count) != CL_OK ||
        data[0] != 0 || data[1] != 255)
        return 1;
#endif
    putchar('0' + (int)count);
    putchar('\n');
    return 0;
}
