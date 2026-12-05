/* SPDX-License-Identifier: MIT */
#include <crisp/crc16.h>

int main(int argc, char **argv)
{
    cl_u16 state = CL_CRC16_INITIAL;
    if (argc > 1) {
#ifdef WITH_CRC
        state = cl_crc16_byte(state, (cl_u8)argv[1][0]);
#else
        state = (cl_u8)argv[1][0];
#endif
    }
    return (int)(state & 255U);
}
