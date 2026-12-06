/* SPDX-License-Identifier: MIT */
#include <crisp/crc16.h>
#include <crisp/popcount16.h>

int main(void)
{
    static const cl_u8 bytes[] = "123456789";
    cl_u16 crc;
    if (cl_crc16(bytes, sizeof(bytes) - 1, &crc) != CL_OK || crc != 0x29b1U)
        return 1;
    return crisp_popcount16((int)(crc >> 8), (int)(crc & 255U)) != 7;
}
