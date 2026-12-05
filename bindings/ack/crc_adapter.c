/* SPDX-License-Identifier: MIT */
#include <crisp/crc16.h>

/* Both halves fit a signed 16-bit language INTEGER. */
static int is_octet(int n)
{
    return n >= 0 && n <= 255;
}

static cl_u16 join_state(int hi, int lo)
{
    return (cl_u16)((unsigned int)hi * 256U + (unsigned int)lo);
}

static void save_state(cl_u16 state, int *hi, int *lo)
{
    *hi = (int)(state >> 8);
    *lo = (int)(state & 255U);
}

void clcrcstep(int *hi, int *lo, int octet, int *status)
{
    if (!is_octet(*hi) || !is_octet(*lo) || !is_octet(octet)) {
        *status = CL_INVALID_ARGUMENT;
        return;
    }
    save_state(cl_crc16_byte(join_state(*hi, *lo), (cl_u8)octet), hi, lo);
    *status = CL_OK;
}

/* The Pascal and Modula-2 bindings both specify a packed 16-byte input. */
void clcrcblock(int *hi, int *lo, const cl_u8 *bytes, int length, int *status)
{
    cl_u16 result;

    if (!is_octet(*hi) || !is_octet(*lo) || length < 0 || length > 16) {
        *status = CL_INVALID_ARGUMENT;
        return;
    }
    *status = cl_crc16_update(join_state(*hi, *lo), bytes, (cl_size)length,
                              &result);
    if (*status == CL_OK)
        save_state(result, hi, lo);
}

/* ACK BASIC CALL pushes variable addresses left to right. */
void clcrcbyte(int *status, const int *octet, int *lo, int *hi)
{
    clcrcstep(hi, lo, *octet, status);
}
