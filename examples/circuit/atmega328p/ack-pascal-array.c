/* SPDX-License-Identifier: MIT */
extern int ack_avr_read_char(const char *source);

/* The standalone Pascal fixture puts string literals in program memory. */
void _asnpca(char *target, int width, const char *source, int length)
{
    int index;
    for (index = 0; index < width; ++index)
        target[index] = index < length ? (char)ack_avr_read_char(source + index) : ' ';
}
