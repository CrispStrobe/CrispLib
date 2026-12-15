/* SPDX-License-Identifier: MIT */
/* ACK EM BASIC CALL passes arguments by reference, in reverse order. */
#include <crisp/uno_kit_controls.h>
#include <crisp/uno_kit_language.h>
#include <crisp/uno_kit_max7219.h>

#define BIND0(name) \
    void clb##name(int *result) { *result = cl##name(); }
#define BIND1(name) \
    void clb##name(int *result, const int *a) { *result = cl##name(*a); }
#define BIND2(name) \
    void clb##name(int *result, const int *b, const int *a) { *result = cl##name(*a, *b); }
#define BIND3(name) \
    void clb##name(int *result, const int *c, const int *b, const int *a) { *result = cl##name(*a, *b, *c); }
#define BIND4(name) \
    void clb##name(int *result, const int *d, const int *c, const int *b, const int *a) \
    { *result = cl##name(*a, *b, *c, *d); }

#if defined(CRISP_UNO_ACK_LCD)
BIND0(parallellcdbegin)
BIND0(parallellcdclear)
BIND2(parallellcdcursor)
BIND1(parallellcdput)
BIND0(parallellcdhome)
BIND0(parallellcdlefttoright)
BIND0(parallellcdrighttoleft)
BIND1(parallellcdautoscroll)
#elif defined(CRISP_UNO_ACK_MAX7219)
BIND2(max7219begin)
BIND0(max7219devices)
BIND2(max7219brightness)
BIND2(max7219sleep)
BIND1(max7219clear)
BIND3(max7219row)
BIND3(max7219column)
BIND4(max7219pixel)
#elif defined(CRISP_UNO_ACK_KEYPAD) || defined(CRISP_UNO_ACK_ENCODER)
BIND1(encoderbegin)
BIND0(encoderpoll)
BIND0(encoderposition)
BIND0(encoderbutton)
#if defined(CRISP_UNO_ACK_KEYPAD)
BIND1(keypadbegin)
BIND1(keypadhold)
BIND0(keypadscan)
BIND1(keypadstate)
BIND1(keypadchar)
#else
BIND1(encodercapture)
BIND1(encoderreset)
BIND1(kitwait)
#endif
#else
#error Select the ACK BASIC Uno kit binding profile.
#endif

#if !defined(CRISP_UNO_ACK_LCD)
/* The small AVR BASIC runtime has no numeric PRINT. A zero kind omits the
 * prefix. Otherwise it emits the given ASCII kind, a space, and the number. */
void clbkitreport(int *result, const int *value, const int *kind)
{
    if (*kind) {
        *result = clkitput(*kind);
        if (*result) return;
        clkitput(' ');
    }
    clkitprint(*value);
    *result = clkitput('\n');
}
#endif
