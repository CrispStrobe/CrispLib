/* SPDX-License-Identifier: MIT */
#ifndef CRISP_TYPES_H
#define CRISP_TYPES_H

#include <limits.h>
#include <stddef.h>

#if CHAR_BIT != 8 || UCHAR_MAX != 255
#error CrispLib CRC16 requires 8-bit bytes
#endif

typedef unsigned char cl_u8;
#if USHRT_MAX == 65535U
typedef unsigned short cl_u16;
#elif UINT_MAX == 65535U
typedef unsigned int cl_u16;
#else
#error CrispLib CRC16 requires an exact 16-bit unsigned type
#endif

/* Rule out padded 16-bit integer types in the public ABI. */
typedef char cl_u16_requires_two_bytes[(sizeof(cl_u16) == 2) ? 1 : -1];

typedef size_t cl_size;
typedef int cl_status;
#define CL_OK 0
#define CL_INVALID_ARGUMENT 1

#endif
