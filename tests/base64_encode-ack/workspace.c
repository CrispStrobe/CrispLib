/* SPDX-License-Identifier: MIT */
#include <crisp/base64_encode.h>

int main(void)
{
    static cl_u8 data[8] = {0, 255, 128, '!'};
    cl_size count;
#ifdef WITH_BASE64_ENCODE
    if (cl_base64_encode(data, 4, data, 7, &count) != CL_INSUFFICIENT_CAPACITY ||
        count != 0 || data[1] != 255 ||
        cl_base64_encode(data, 3, data + 1, 4, &count) != CL_INVALID_ARGUMENT ||
        count != 0 || data[1] != 255 ||
        cl_base64_encode(data, 4, data, 8, &count) != CL_OK ||
        count != 8 || data[0] != 'A' || data[2] != '+' || data[5] != 'Q' || data[7] != '=')
        return 1;
#endif
    return 0;
}
