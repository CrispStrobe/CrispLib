/* SPDX-License-Identifier: MIT */
#include <stc89.h>

/* Keep sample reporting on the polled UART inside the 8 KiB image. */
#if defined(CRISP_STC89_I2C_WORKBENCH) || defined(CRISP_STC89_SPI_WORKBENCH)
static void report(int result)
#else
void clbreport(const int *value)
#endif
{
#ifdef CRISP_STC89_I2C_WORKBENCH
    const char *text = result == 2 ? "I2C HELD\n" : result ? "I2C ERROR\n" : "I2C OK\n";
#elif defined(CRISP_STC89_SPI_WORKBENCH)
    const char *text = result ? "BUS ERROR\n" : "BUS OK\n";
#else
    const char *text = *value ? "SENSOR ERROR\n" : "SENSOR OK\n";
#endif
#ifdef CRISP_STC89_SENSOR_WORKBENCH
    if (*value == -7) text = "SENSOR ID\n";
    if (*value == -8) text = "SENSOR READY\n";
    if (*value == -9) text = "SENSOR CRC\n";
#endif
    while (*text) {
        while (!GETB(TI))
            ;
        CLRB(TI);
        SBUF = (unsigned char)*text++;
    }
}

#if defined(CRISP_STC89_I2C_WORKBENCH) || defined(CRISP_STC89_SPI_WORKBENCH)
void clreport(int result)
{
    report(result);
}

void clbreport(const int *result)
{
    report(*result);
}
#endif
