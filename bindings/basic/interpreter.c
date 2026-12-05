/* SPDX-License-Identifier: MIT */
#include <stddef.h>
#include "arguments.h"

/* BBCSDL's Linux x86-64 integer SYS dispatcher uses word-sized arguments
 * and an integer return register. No pointer crosses the BASIC API. */
long long cl_basic_sys_crc16(size_t state, size_t octet)
{
    if (state > 65535 || octet > 255) return -1;
    return cl_basic_crc16((long)state, (long)octet);
}
