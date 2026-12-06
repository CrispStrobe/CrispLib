/* SPDX-License-Identifier: MIT */
#include <crisp/hex_encode.h>
#include <stdio.h>

int main(void)
{
    cl_u8 data[4] = {0, 255, 0, 0};
    cl_size count = 0;
#ifdef WITH_HEX_ENCODE
    if (cl_hex_encode(data, 2, data, 4, &count) != CL_OK ||
        data[0] != '0' || data[1] != '0' || data[2] != 'f' || data[3] != 'f')
        return 1;
#endif
    putchar('0' + (int)count);
    putchar('\n');
    return 0;
}
