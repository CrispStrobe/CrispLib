/* SPDX-License-Identifier: MIT */
#include <crisp/ceildiv.h>

int main(void)
{
#ifdef WITH_CEILDIV
    if (cl_ceildiv(0, 1) != 0 || cl_ceildiv(32767, 2) != 16384 ||
        cl_ceildiv(32767, 1) != 32767 || cl_ceildiv(0, 0) != -1)
        return 1;
#endif
    return 0;
}
