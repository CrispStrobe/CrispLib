/* SPDX-License-Identifier: MIT */
#include <crisp/crc16.h>

int main(void)
{
    static const cl_u8 digits[] = {49, 50, 51, 52, 53, 54, 55, 56, 57};
    cl_u16 result = 0x1234U;

    if (cl_crc16_update(0U, NULL, 1, &result) != CL_INVALID_ARGUMENT ||
        result != 0x1234U)
        return 1;
    if (cl_crc16(digits, sizeof digits, NULL) != CL_INVALID_ARGUMENT ||
        cl_crc16(NULL, 0, NULL) != CL_INVALID_ARGUMENT)
        return 2;
    if (cl_crc16(NULL, 0, &result) != CL_OK || result != CL_CRC16_INITIAL)
        return 3;
    if (cl_crc16_update(0x1234U, NULL, 0, &result) != CL_OK ||
        result != 0x1234U)
        return 4;
    if (cl_crc16(digits, sizeof digits, &result) != CL_OK || result != 0x29b1U)
        return 5;
    return 0;
}
