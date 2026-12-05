/* SPDX-License-Identifier: MIT */
#include <crisp/search.h>

/* ACK INTEGER and C int have the same width on the qualified targets.
 * Wide frontends can supply values outside the signed 16-bit domain. */
static int valid_i16(int value)
{
#if INT_MAX > 32767
    return value >= (-32767 - 1) && value <= 32767;
#else
    (void)value;
    return 1;
#endif
}

void clsearch(const int *values, int length, int key,
              int *position, int *found, int *status)
{
    cl_i16 narrow[16];
    cl_size result;
    cl_u8 present;
    int i;

    *status = CL_INVALID_ARGUMENT;
    if (length < 0 || length > 16 || !valid_i16(key))
        return;
    for (i = 0; i < length; ++i) {
        if (!valid_i16(values[i]))
            return;
        narrow[i] = (cl_i16)values[i];
    }
    *status = cl_i16_lower_bound(narrow, (cl_size)length, (cl_i16)key,
                                 &result, &present);
    if (*status == CL_OK) {
        *position = (int)result;
        *found = (int)present;
    }
}

/* BASIC CALL pushes variable references left to right, opposite to C. */
void clbsvalid(int *status, const int *value)
{
    *status = valid_i16(*value) ? CL_OK : CL_INVALID_ARGUMENT;
}

void clbsmid(int *status, int *middle, const int *key,
             const int *upper, const int *lower)
{
    if (*lower < 0 || *upper < *lower || !valid_i16(*key)) {
        *status = CL_INVALID_ARGUMENT;
        return;
    }
    *middle = (int)cl_search_midpoint((cl_size)*lower, (cl_size)*upper);
    *status = CL_OK;
}

void clbsstep(int *status, const int *key, const int *sample, int *upper, int *lower)
{
    cl_size lo, hi;
    if (*lower < 0 || *upper < 0 || !valid_i16(*key) || !valid_i16(*sample)) {
        *status = CL_INVALID_ARGUMENT;
        return;
    }
    lo = (cl_size)*lower;
    hi = (cl_size)*upper;
    *status = cl_i16_search_step(&lo, &hi, (cl_i16)*sample, (cl_i16)*key);
    if (*status == CL_OK) {
        *lower = (int)lo;
        *upper = (int)hi;
    }
}
