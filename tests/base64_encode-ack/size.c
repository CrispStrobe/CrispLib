/* SPDX-License-Identifier: MIT */
#include <crisp/base64_encode.h>
#include <stdio.h>

int main(void)
{
    cl_u8 data[4] = {0, 255, 0, 0};
    cl_size count = 0;
#ifdef WITH_BASE64_ENCODE
    if (cl_base64_encode(data, 2, data, 4, &count) != CL_OK ||
        data[0] != 'A' || data[1] != 'P' || data[2] != '8' || data[3] != '=')
        return 1;
#endif
    putchar('0' + (int)count);
    putchar('\n');
    return 0;
}
