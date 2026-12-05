/* SPDX-License-Identifier: MIT */
#include <crisp/base64.h>

/* ASCII code points; independent of the compiler's execution character set. */
static int sextet(cl_u8 code)
{
    if (code >= 65 && code <= 90)
        return code - 65;
    if (code >= 97 && code <= 122)
        return code - 97 + 26;
    if (code >= 48 && code <= 57)
        return code - 48 + 52;
    if (code == 43)
        return 62;
    if (code == 47)
        return 63;
    return -1;
}

cl_status cl_base64_decode(const cl_u8 *src, cl_size length,
                           cl_u8 *dst, cl_size capacity, cl_size *written)
{
    cl_size i, offset, digits, count;
    int padding = 0;
    int a, b, c, d;

    if (written == NULL)
        return CL_INVALID_ARGUMENT;
    *written = 0;
    if ((length && src == NULL) || (capacity && dst == NULL) || length % 4)
        return CL_INVALID_ARGUMENT;
    if (!length)
        return CL_OK;
    if (src[length - 1] == 61) {
        padding = 1;
        if (src[length - 2] == 61)
            padding = 2;
    }
    digits = length - padding;
    for (i = 0; i < digits; ++i)
        if (sextet(src[i]) < 0)
            return CL_INVALID_ARGUMENT;
    if ((padding == 2 && (sextet(src[digits - 1]) & 15)) ||
        (padding == 1 && (sextet(src[digits - 1]) & 3)))
        return CL_INVALID_ARGUMENT;

    count = length / 4 * 3 - padding;
    if (count > capacity)
        return CL_INSUFFICIENT_CAPACITY;
    if (src != dst) {
        /* Comparing offsets for equality also works across separate objects.
         * Only the destination prefix participates in the overlap check. */
        for (i = 1; i < length; ++i)
            if (src + i == dst)
                return CL_INVALID_ARGUMENT;
        for (i = 1; i < count; ++i)
            if (dst + i == src)
                return CL_INVALID_ARGUMENT;
    }
    offset = 0;
    for (i = 0; i < length; i += 4) {
        /* Load the full quartet before writing so exact in-place is safe. */
        a = sextet(src[i]);
        b = sextet(src[i + 1]);
        c = sextet(src[i + 2]);
        d = sextet(src[i + 3]);
        dst[offset++] = (cl_u8)(a * 4 + b / 16);
        if (c >= 0)
            dst[offset++] = (cl_u8)((b & 15) * 16 + c / 4);
        if (d >= 0)
            dst[offset++] = (cl_u8)((c & 3) * 64 + d);
    }
    *written = count;
    return CL_OK;
}
