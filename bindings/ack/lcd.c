/* SPDX-License-Identifier: MIT */
#include "basic-string.h"
#include <crisp/lcd_circuit.h>
void clblcdbegin(int *status, const int *backlight, const int *geometry,
               const int *address, const int *bus)
{
    *status = crisp_lcd_begin(*bus, *address, *geometry, *backlight);
}
void clblcdclear(int *status) { *status = crisp_lcd_clear(); }
void clblcdcursor(int *status, const int *row, const int *column)
{
    *status = crisp_lcd_set_cursor(*column, *row);
}
void clblcdprint(int *status, const struct ack_basic_string *const *message)
{
    const struct ack_basic_string *value = *message;
    *status = value ? crisp_lcd_write(value->text, value->length) : -1;
}
