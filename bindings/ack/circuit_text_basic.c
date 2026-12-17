/* SPDX-License-Identifier: MIT */
#include <crisp/circuit_api.h>
#include "basic-string.h"

void clblcd16text(int *result, const struct ack_basic_string *const *message)
{
    const struct ack_basic_string *value = *message;
    *result = value ? cllcd16text(value->text, value->length) : -1;
}

void clblcd20text(int *result, const struct ack_basic_string *const *message)
{
    const struct ack_basic_string *value = *message;
    *result = value ? cllcd20text(value->text, value->length) : -1;
}

void clboledtext(int *result, const struct ack_basic_string *const *message,
    const int *ink, const int *y, const int *x)
{
    const struct ack_basic_string *value = *message;
    *result = value ? cloledtext(*x, *y, *ink, value->text, value->length) : -1;
}
