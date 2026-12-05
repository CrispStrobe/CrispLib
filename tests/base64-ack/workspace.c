/* SPDX-License-Identifier: MIT */
#include <crisp/base64.h>
#include <stdio.h>

int main(void)
{
    static cl_u8 input[] = {'Z', 'm', '9', 'v', 'A', 'P', '8', '='};
    static cl_u8 out[6];
    cl_size count;
#ifdef WITH_BASE64
    if (cl_base64_decode(input, 8, out, 5, &count) != CL_OK ||
        count != 5 || out[0] != 'f' || out[4] != 255 ||
        cl_base64_decode(input, 8, out, 4, &count) != CL_INSUFFICIENT_CAPACITY ||
        cl_base64_decode(input, 8, input + 1, 5, &count) != CL_INVALID_ARGUMENT)
        return 1;
    input[6] = '9';
    if (cl_base64_decode(input, 8, out, 6, &count) != CL_INVALID_ARGUMENT ||
        count != 0 || out[4] != 255)
        return 1;
#endif
    return 0;
}
