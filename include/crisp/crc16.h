/* SPDX-License-Identifier: MIT */
#ifndef CRISP_CRC16_H
#define CRISP_CRC16_H

#include <crisp/types.h>

#define CL_CRC16_INITIAL 0xffffU

#ifdef __cplusplus
extern "C" {
#endif

cl_u16 cl_crc16_byte(cl_u16 state, cl_u8 octet);
cl_status cl_crc16_update(cl_u16 state, const cl_u8 *data, cl_size length,
                          cl_u16 *result);
cl_status cl_crc16(const cl_u8 *data, cl_size length, cl_u16 *result);

#ifdef __cplusplus
}
#endif

#endif
