/* SPDX-License-Identifier: MIT */
#include <crisp/hex_encode.h>
#include <stdio.h>

/* 32,767 octets encode to 65,534; the very next length needs 65,536.
 * This EM22 fixture provides the complete input object for each call. */
static cl_u8 input[32768U];

int main(void)
{
    cl_u8 guard = 119;
    cl_size written = 17;
    if (sizeof(cl_size) != 2)
        return 1;
    if (cl_hex_encode(input, 32767U, &guard, 1, &written) != CL_INSUFFICIENT_CAPACITY ||
        written != 0 || guard != 119)
        return 1;
    written = 17;
    if (cl_hex_encode(input, 32768U, &guard, 1, &written) != CL_INSUFFICIENT_CAPACITY ||
        written != 0 || guard != 119)
        return 1;
    puts("EM22 HEX ENCODE LIMITS OK");
    return 0;
}
