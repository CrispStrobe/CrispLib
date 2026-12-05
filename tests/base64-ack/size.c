/* SPDX-License-Identifier: MIT */
#include <crisp/base64.h>
#include <stdio.h>

int main(void)
{
    cl_u8 data[] = {'A', 'P', '8', '='};
    cl_size count = 0;
#ifdef WITH_BASE64
    if (cl_base64_decode(data, 4, data, 2, &count) != CL_OK ||
        data[0] != 0 || data[1] != 255)
        return 1;
#endif
    putchar('0' + (int)count);
    putchar('\n');
    return 0;
}
