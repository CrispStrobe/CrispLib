/* SPDX-License-Identifier: MIT */
#include <crisp/base64_encode.h>
#include "base64encode-abi.h"

#define BLOCK_SIZE 16

void clb64encode(const cl_u8 *source, int length, cl_u8 *dest, int capacity,
                 int *written, int *status)
{
    cl_size count;

    *written = 0;
    if (length < 0 || length > BLOCK_SIZE || capacity < 0 || capacity > BLOCK_SIZE) {
        *status = CL_INVALID_ARGUMENT;
        return;
    }
    *status = cl_base64_encode(source, (cl_size)length, dest, (cl_size)capacity, &count);
    *written = (int)count;
}

/* ACK BASIC passes integer references in reverse order. Convert into packed
 * octets, then commit only the active prefix of a successfully encoded block. */
void clbben(int *status, int *written, const int *capacity, int *dest,
            const int *length, const int *source)
{
    cl_u8 input[BLOCK_SIZE], output[BLOCK_SIZE];
    int i, n = *length, cap = *capacity;
    cl_size count;

    *written = 0;
    *status = CL_INVALID_ARGUMENT;
    if (n < 0 || n > BLOCK_SIZE || cap < 0 || cap > BLOCK_SIZE)
        return;
    for (i = 0; i < n; ++i) {
        if (source[i] < 0 || source[i] > 255)
            return;
        input[i] = (cl_u8)source[i];
    }
    *status = cl_base64_encode(input, (cl_size)n, output, (cl_size)cap, &count);
    if (*status != CL_OK)
        return;
    if (source != dest && count != 0) {
        for (i = 1; i < n; ++i) {
            if (source + i == dest) {
                *status = CL_INVALID_ARGUMENT;
                return;
            }
        }
        for (i = 1; i < (int)count; ++i) {
            if (dest + i == source) {
                *status = CL_INVALID_ARGUMENT;
                return;
            }
        }
    }
    for (i = 0; i < (int)count; ++i)
        dest[i] = output[i];
    *written = (int)count;
}
