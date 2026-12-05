/* SPDX-License-Identifier: MIT */
#include <crisp/ini.h>
#include "ini-abi.h"

void clinifield(const cl_u8 *source, int length, int capacity, int field,
                int *result)
{
    *result = cl_ini_field(source, length, capacity, field);
}

/* ACK BASIC supplies references in reverse order and stores bytes in INTEGERs. */
void clbini(int *result, const int *field, const int *capacity,
            const int *length, const int *source)
{
    cl_u8 bytes[CL_INI_MAX_BYTES];
    int i;
    int n = *length;
    int cap = *capacity;
    int index = *field;

    if (n < 0 || n > CL_INI_MAX_BYTES || cap < 0 || cap > CL_INI_MAX_BYTES ||
        index < -1 || index >= CL_INI_MAX_BYTES) {
        *result = CL_INI_RANGE;
        return;
    }
    for (i = 0; i < n; ++i) {
        if (source[i] < 0 || source[i] > 255) {
            *result = CL_INI_INVALID;
            return;
        }
        bytes[i] = (cl_u8)source[i];
    }
    *result = cl_ini_field(bytes, n, cap, index);
}
