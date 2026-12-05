/* SPDX-License-Identifier: MIT */
#ifndef CL_LOGO_SEARCH_NUMBER_H
#define CL_LOGO_SEARCH_NUMBER_H
static long cl_logo_search_integer(float n)
{
    if (!(n >= -32767 && n <= 32767) || (float)(long)n != n) return -32769L;
    return (long)n;
}
#endif
