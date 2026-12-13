/* SPDX-License-Identifier: MIT */
#include "basic-string.h"
#include <crisp/circuit.h>
#include <crisp/ssd1306_circuit.h>
void clboledbegin(int *status, const int *address, const int *bus)
{
    *status = crisp_oled_begin(*bus, *address);
}
void clbsh1106begin(int *status, const int *column, const int *address, const int *bus)
{
    *status = crisp_oled_begin_sh1106(*bus, *address, *column);
}
void clboledfill(int *status, const int *ink) { *status = crisp_oled_fill(*ink); }
void clboledtext(int *status, const int *ink, const struct ack_basic_string *const *message,
    const int *y, const int *x)
{
    const struct ack_basic_string *value = *message;
    *status = value ? crisp_oled_text(*x, *y, value->text, value->length, *ink) : -1;
}
void clboledshow(int *status) { *status = crisp_oled_show(); }

void clboledcapture(int *status, const int *ink, const int *y, const int *x)
{
    *status = clcircuit(CL_CIRCUIT_OLED_CONSOLE, 1, *x, *y, *ink);
}

void clboledrestore(int *status)
{
    *status = clcircuit(CL_CIRCUIT_OLED_CONSOLE, 0, 0, 0, 0);
}
