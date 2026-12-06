/* SPDX-License-Identifier: MIT */
#include <crisp/base64_encode.h>

/* Wire bytes are ASCII, even when the execution character set differs. */
static cl_u8 alphabet(int value)
{
    if (value < 26)
        return (cl_u8)(65 + value);
    if (value < 52)
        return (cl_u8)(97 + value - 26);
    if (value < 62)
        return (cl_u8)(48 + value - 52);
    return (cl_u8)(value == 62 ? 43 : 47);
}

cl_status cl_base64_encode(const cl_u8 *src, cl_size length,
                           cl_u8 *dst, cl_size capacity, cl_size *written)
{
    cl_size groups, count, offset, i;
    int tail, a, b, c;

    if (written == NULL)
        return CL_INVALID_ARGUMENT;
    *written = 0;
    if ((length && src == NULL) || (capacity && dst == NULL))
        return CL_INVALID_ARGUMENT;
    if (!length)
        return CL_OK;

    /* Divide first. Neither a rounding addition to length nor a multiplication
     * by four may wrap, including on the 16-bit size model. */
    groups = length / 3 + (length % 3 != 0);
    if (groups > capacity / 4)
        return CL_INSUFFICIENT_CAPACITY;
    count = groups * 4;
    if (src != dst) {
        /* Only compare pointers for equality, also across separate objects. */
        for (i = 1; i < length; ++i)
            if (src + i == dst)
                return CL_INVALID_ARGUMENT;
        for (i = 1; i < count; ++i)
            if (dst + i == src)
                return CL_INVALID_ARGUMENT;
    }

    /* Read a complete group before expanding it, starting at the end so the
     * same buffer can safely hold both the source and its longer encoding. */
    tail = (int)(length % 3);
    if (tail == 0)
        tail = 3;
    offset = count;
    while (length) {
        length -= tail;
        offset -= 4;
        a = src[length];
        b = tail >= 2 ? src[length + 1] : 0;
        c = tail == 3 ? src[length + 2] : 0;
        dst[offset] = alphabet(a >> 2);
        dst[offset + 1] = alphabet(((a & 3) << 4) | (b >> 4));
        dst[offset + 2] = tail >= 2 ? alphabet(((b & 15) << 2) | (c >> 6)) : 61;
        dst[offset + 3] = tail == 3 ? alphabet(c & 63) : 61;
        tail = 3;
    }
    *written = count;
    return CL_OK;
}
