/* SPDX-License-Identifier: MIT */
#include <crisp/hex_encode.h>

/* ASCII wire values are independent of the compiler's execution charset. */
static cl_u8 hex_digit(unsigned int digit)
{
    return (cl_u8)(digit < 10 ? 48 + digit : 97 + digit - 10);
}

cl_status cl_hex_encode(const cl_u8 *src, cl_size length,
                        cl_u8 *dst, cl_size capacity, cl_size *written)
{
    cl_size count, i;
    cl_u8 value;

    if (written == NULL)
        return CL_INVALID_ARGUMENT;
    *written = 0;
    if ((length && src == NULL) || (capacity && dst == NULL))
        return CL_INVALID_ARGUMENT;
    if (length > capacity / 2)
        return CL_INSUFFICIENT_CAPACITY;
    count = length * 2;
    if (src != dst) {
        /* Equality is defined even for pointers into different objects. */
        for (i = 1; i < length; ++i)
            if (src + i == dst)
                return CL_INVALID_ARGUMENT;
        for (i = 1; i < count; ++i)
            if (dst + i == src)
                return CL_INVALID_ARGUMENT;
    }
    /* Read backwards so that exact in-place expansion is safe. */
    while (length) {
        --length;
        value = src[length];
        dst[2 * length] = hex_digit(value >> 4);
        dst[2 * length + 1] = hex_digit(value & 15);
    }
    *written = count;
    return CL_OK;
}
