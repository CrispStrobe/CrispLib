/* SPDX-License-Identifier: MIT */
#include <crisp/crc16.h>

cl_u16 cl_crc16_byte(cl_u16 state, cl_u8 octet)
{
    unsigned int value = (unsigned int)state ^ ((unsigned int)octet << 8);
    unsigned int bit;

    for (bit = 0; bit < 8; ++bit) {
        if (value & 0x8000U)
            value = ((value << 1) ^ 0x1021U) & 0xffffU;
        else
            value = (value << 1) & 0xffffU;
    }
    return (cl_u16)value;
}

cl_status cl_crc16_update(cl_u16 state, const cl_u8 *data, cl_size length,
                          cl_u16 *result)
{
    if (result == NULL || (data == NULL && length != 0))
        return CL_INVALID_ARGUMENT;

    while (length != 0) {
        state = cl_crc16_byte(state, *data++);
        --length;
    }
    *result = state;
    return CL_OK;
}

cl_status cl_crc16(const cl_u8 *data, cl_size length, cl_u16 *result)
{
    return cl_crc16_update(CL_CRC16_INITIAL, data, length, result);
}
