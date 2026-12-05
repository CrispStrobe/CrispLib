/* SPDX-License-Identifier: MIT */
#include <crisp/hex.h>

int cl_hex_digit(int code)
{
    if (code >= 48 && code <= 57)
        return code - 48;
    if (code >= 65 && code <= 70)
        return code - 55;
    if (code >= 97 && code <= 102)
        return code - 87;
    return -1;
}

int cl_hex_pair(int high, int low)
{
    int first = cl_hex_digit(high);
    int second = cl_hex_digit(low);
    if (first < 0 || second < 0)
        return -1;
    return first * 16 + second;
}

cl_status cl_hex_decode(const cl_u8 *src, cl_size length,
                        cl_u8 *dst, cl_size capacity, cl_size *written)
{
    cl_size i;
    cl_size count = length / 2;

    if (written == NULL)
        return CL_INVALID_ARGUMENT;
    *written = 0;
    if ((length != 0 && src == NULL) || (capacity != 0 && dst == NULL) ||
        length % 2 != 0)
        return CL_INVALID_ARGUMENT;
    /* Validate before writing, even if the output buffer is too short. */
    for (i = 0; i < length; ++i) {
        if (cl_hex_digit(src[i]) < 0)
            return CL_INVALID_ARGUMENT;
    }
    if (count > capacity)
        return CL_INSUFFICIENT_CAPACITY;
    if (src != dst) {
        /* Pointer order and subtraction are undefined across objects.
         * For intersecting ranges, one start must lie inside the other. */
        for (i = 1; i < length; ++i)
            if (src + i == dst)
                return CL_INVALID_ARGUMENT;
        for (i = 1; i < count; ++i)
            if (dst + i == src)
                return CL_INVALID_ARGUMENT;
    }
    for (i = 0; i < count; ++i)
        dst[i] = (cl_u8)cl_hex_pair(src[2 * i], src[2 * i + 1]);
    *written = count;
    return CL_OK;
}
