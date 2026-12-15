/* SPDX-License-Identifier: MIT */
#include <stdio.h>
#include "crisp/technic.h"

int main(void)
{
    const int axes[4] = {3, 0, 0, 0};
    char frame[CRISP_TECHNIC_FRAME_CAPACITY];
    int length = crisp_technic_frame(frame, sizeof frame, axes, 4);
    if (!length)
        return 1;
    return fwrite(frame, 1, (size_t)length, stdout) == (size_t)length ? 0 : 1;
}
