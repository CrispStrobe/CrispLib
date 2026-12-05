/* SPDX-License-Identifier: MIT */
#include <crisp/hex.h>
#include "hex-abi.h"

#define BLOCK_SIZE 16

void clhexdecode(const cl_u8 *source, int length, cl_u8 *dest, int capacity,
                 int *written, int *status)
{
    cl_size count;

    *written = 0;
    if (length < 0 || length > BLOCK_SIZE || capacity < 0 || capacity > BLOCK_SIZE) {
        *status = CL_INVALID_ARGUMENT;
        return;
    }
    *status = cl_hex_decode(source, (cl_size)length, dest, (cl_size)capacity, &count);
    *written = (int)count;
}

/* CALL passes INTEGER references in reverse order. The byte arrays at the
 * C boundary are packed, whereas BASIC stores each element in a machine int.
 * Stage both arrays so a failed conversion cannot modify the destination.
 * The caller supplies length and capacity accessible elements respectively. */
void clbhex(int *status, int *written, const int *capacity, int *dest,
            const int *length, const int *source)
{
    cl_u8 input[BLOCK_SIZE], output[BLOCK_SIZE];
    int i, n = *length, cap = *capacity;
    cl_size count;

    *status = CL_INVALID_ARGUMENT;
    *written = 0;
    if (n < 0 || n > BLOCK_SIZE || cap < 0 || cap > BLOCK_SIZE)
        return;
    for (i = 0; i < n; ++i) {
        if (source[i] < 0 || source[i] > 255)
            return;
        input[i] = (cl_u8)source[i];
    }
    if (source != dest && n > 0 && cap >= n / 2 && n >= 2) {
        for (i = 1; i < n; ++i)
            if (source + i == dest)
                return;
        for (i = 1; i < n / 2; ++i)
            if (dest + i == source)
                return;
    }
    *status = cl_hex_decode(input, (cl_size)n, output, (cl_size)cap, &count);
    if (*status == CL_OK) {
        for (i = 0; i < (int)count; ++i)
            dest[i] = output[i];
        *written = (int)count;
    }
}
