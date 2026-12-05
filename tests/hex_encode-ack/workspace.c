/* SPDX-License-Identifier: MIT */
#include <crisp/hex_encode.h>

int main(void)
{
    static cl_u8 data[8] = {0, 255, 128, '!'};
    cl_size count;
#ifdef WITH_HEX_ENCODE
    if (cl_hex_encode(data, 4, data, 7, &count) != CL_INSUFFICIENT_CAPACITY ||
        count != 0 || data[1] != 255 ||
        cl_hex_encode(data, 3, data + 1, 6, &count) != CL_INVALID_ARGUMENT ||
        count != 0 || data[1] != 255 ||
        cl_hex_encode(data, 4, data, 8, &count) != CL_OK ||
        count != 8 || data[0] != '0' || data[2] != 'f' || data[5] != '0' || data[7] != '1')
        return 1;
#endif
    return 0;
}
