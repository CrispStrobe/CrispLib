/* SPDX-License-Identifier: MIT */
#include <stdio.h>
#include "sensor-console.h"

#if defined(CRISP_MICROBIT_KEYPAD) || defined(CRISP_MICROBIT_GPIO_PERIPHERALS) || defined(CRISP_MICROBIT_SERVO) || defined(CRISP_MICROBIT_BASIC_GPIO)
extern int crisp_microbit_gpio_init(void);
#else
extern int crisp_microbit_i2c_init(void);
#endif
extern int crisp_microbit_program(void);
#ifdef CRISP_MICROBIT_I2C_PERIPHERALS
extern int crisp_lcd_console_write(const char *, int);
#elif defined(CRISP_MICROBIT_OLED)
extern int crisp_oled_console_write(const char *, int);
#endif

int _write(int fd, const char *text, int length)
{
    int index;
    if (fd != 1 && fd != 2)
        return -1;
#ifdef CRISP_MICROBIT_I2C_PERIPHERALS
    if (fd == 1 && crisp_lcd_console_write(text, length))
        return length;
#elif defined(CRISP_MICROBIT_OLED)
    if (fd == 1 && crisp_oled_console_write(text, length))
        return length;
#endif
    for (index = 0; index < length; ++index)
        sensor_console_byte((unsigned char)text[index]);
    return length;
}

int main(void)
{
    int status;
    sensor_console_init();
#if defined(CRISP_MICROBIT_I2C_PERIPHERALS) || defined(CRISP_MICROBIT_OLED) || defined(CRISP_MICROBIT_BASIC_GPIO)
    /* Forward text and button prompts before the next circuit operation. */
    setvbuf(stdout, NULL, _IONBF, 0);
#endif
#if defined(CRISP_MICROBIT_KEYPAD) || defined(CRISP_MICROBIT_GPIO_PERIPHERALS) || defined(CRISP_MICROBIT_SERVO) || defined(CRISP_MICROBIT_BASIC_GPIO)
    if (crisp_microbit_gpio_init())
#else
    if (crisp_microbit_i2c_init())
#endif
        return 1;
    status = crisp_microbit_program();
    fflush(stdout);
    return status;
}
