/* SPDX-License-Identifier: MIT */
#include <crisp/popcount16.h>

int crisp_popcount16(int high, int low)
{
    unsigned int word;
    int count = 0;

    if (high < 0 || high > 255 || low < 0 || low > 255)
        return -1;
    word = ((unsigned int)high << 8) | (unsigned int)low;
    while (word != 0) {
        word &= word - 1U;
        ++count;
    }
    return count;
}
