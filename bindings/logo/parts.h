/* SPDX-License-Identifier: MIT */
#ifndef CRISPLIB_LOGO_PARTS_H
#define CRISPLIB_LOGO_PARTS_H

#include <crisp/crc16.h>

/* Compact Logo's value range is -32767..32767. Two octets represent
 * every CRC state, including 0x8000 and 0xffff, on every Logo route. */
static int cl_logo_crc16_part(int hi, int lo, int octet, int high_part)
{
    cl_u16 state;
    if (hi < 0 || hi > 255 || lo < 0 || lo > 255 || octet < 0 || octet > 255)
        return -1;
    state = (cl_u16)(((unsigned int)hi << 8) | (unsigned int)lo);
    state = cl_crc16_byte(state, (cl_u8)octet);
    return high_part ? (int)(state >> 8) : (int)(state & 255U);
}
#endif
