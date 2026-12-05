/* SPDX-License-Identifier: MIT */
#include <crisp/popcount16.h>
#include <limits.h>
#include <stdio.h>

int main(void)
{
    /* Count each nibble independently of the provider's word operations. */
    static const int nibble[16] = {0,1,1,2,1,2,2,3,1,2,2,3,2,3,3,4};
    static const int invalid[] = {INT_MIN, -1, 256, INT_MAX};
    int high, low, expected;
    unsigned int i;

    for (high = 0; high < 256; ++high) {
        for (low = 0; low < 256; ++low) {
            expected = nibble[high / 16] + nibble[high % 16]
                     + nibble[low / 16] + nibble[low % 16];
            if (crisp_popcount16(high, low) != expected)
                return 1;
        }
    }
    for (i = 0; i < sizeof(invalid) / sizeof(invalid[0]); ++i) {
        if (crisp_popcount16(invalid[i], 255) != -1 ||
            crisp_popcount16(255, invalid[i]) != -1)
            return 1;
    }
    puts("POP16 OK");
    return 0;
}
