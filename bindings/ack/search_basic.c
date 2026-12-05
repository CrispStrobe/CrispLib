/* SPDX-License-Identifier: MIT */
#include <crisp/search.h>

#include "search_range.h"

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
