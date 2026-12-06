/* SPDX-License-Identifier: MIT */
#include <crisp/popcount16.h>

int main(void)
{
#ifdef WITH_POPCOUNT16
    if (crisp_popcount16(255, 255) != 16 || crisp_popcount16(128, 0) != 1 ||
        crisp_popcount16(-1, 0) != -1)
        return 1;
#endif
    return 0;
}
