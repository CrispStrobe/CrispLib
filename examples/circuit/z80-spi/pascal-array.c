/* SPDX-License-Identifier: MIT */
#include <string.h>

/* ACK copies a literal into a packed array before passing it to the LCD.
 * Supply that operation without pulling in the dynamic-array runtime. */
void _asnpca(char *array, int width, const char *literal, int length)
{
    int preserved = length < width ? length : width;
    memcpy(array, literal, preserved);
    memset(array + preserved, ' ', width - preserved);
}
