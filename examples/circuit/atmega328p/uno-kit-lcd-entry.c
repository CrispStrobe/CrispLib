/* SPDX-License-Identifier: MIT */
/* LCD RS D12, E D11, DB4..DB7 D5..D2, RW grounded. */
#include <crisp/uno_kit_controls.h>

int main(void)
{
    if (clparallellcdautoscroll(1) != -1 || clparallellcdbegin() != 0 ||
        clparallellcdautoscroll(2) != -1) return 1;
    if (clparallellcdput('A') || clparallellcdput('B')) return 1;

    /* From row two, column two, write 321 right to left to get 123. */
    if (clparallellcdrighttoleft() || clparallellcdcursor(2, 1) ||
        clparallellcdput('3') || clparallellcdput('2') || clparallellcdput('1')) return 1;
    if (clparallellcdautoscroll(1) || clparallellcdcursor(4, 1) ||
        clparallellcdput('!')) return 1;

    /* Updating direction keeps autoscroll on. */
    if (clparallellcdlefttoright() || clparallellcdcursor(2, 0) ||
        clparallellcdput('C') || clparallellcdput('D')) return 1;
    if (clparallellcdautoscroll(0) || clparallellcdput('E')) return 1;
    /* Home reveals ABCDE and 123 ! on the two rows. */
    return clparallellcdhome() != 0;
}
