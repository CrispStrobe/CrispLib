/* SPDX-License-Identifier: MIT */
#include "crisp/technic.h"

int crisp_technic_frame(char *out, int capacity, const int *axes, int count)
{
    int i;
    if (!out || !axes || (count != 4 && count != 5) || capacity < count + 3)
        return 0;
    for (i = 0; i < count; ++i)
        if (axes[i] < -7 || axes[i] > 7)
            return 0;
    out[0] = 'T';
    out[1] = 'D';
    for (i = 0; i < count; ++i)
        out[2 + i] = (char)('H' + axes[i]);
    out[2 + count] = '\n';
    return count + 3;
}

int crisp_technic_contact(crisp_technic_write write, void *context, int positive,
                          int negative, int command)
{
    int first, second, result;
    if (!write || positive < 0 || negative < 0 || positive == negative ||
            command < -7 || command > 7)
        return -1;
    first = command > 0 ? negative : positive;
    second = command > 0 ? positive : negative;
    result = write(context, first, 0);
    if (result != 0)
        return result;
    return write(context, second, command != 0);
}
