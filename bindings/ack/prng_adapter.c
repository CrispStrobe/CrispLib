/* SPDX-License-Identifier: MIT */
#include <crisp/prng.h>
#include "prng-abi.h"

/* The Pascal and Modula-2 identifiers contain no underscore. */
int clprngnext(int state)
{
    return cl_prng_next(state);
}

/* ACK BASIC CALL supplies references in reverse argument order. */
void clbprng(int *result, const int *state)
{
    *result = cl_prng_next(*state);
}
