/* SPDX-License-Identifier: MIT */
#include <crisp/hex.h>
#include <stdio.h>

int main(void)
{
    cl_u8 output = 48;
#ifdef WITH_HEX
    static const cl_u8 text[] = {52, 49};
    cl_size written;
    if (cl_hex_decode(text, 2, &output, 1, &written) != CL_OK || written != 1)
        return 1;
#endif
    putchar(output);
    putchar('\n');
    return 0;
}
