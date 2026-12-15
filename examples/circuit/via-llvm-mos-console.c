/* SPDX-License-Identifier: MIT */
/* Console-only stdio hooks for the LLVM-MOS Eater target. */
#include <errno.h>
#include <fcntl.h>
#include <unistd.h>

extern void __chrout(char value);
#if defined(CRISP_OLED_TEXT_EXAMPLE)
extern int crisp_oled_console_write(const char *, int);
#define display_console_write crisp_oled_console_write
#elif defined(CRISP_LCD20_EXAMPLE) || defined(CRISP_LCD16_EXAMPLE)
extern int crisp_lcd_console_write(const char *, int);
#define display_console_write crisp_lcd_console_write
#endif

int write(int fd, const void *buf, unsigned count)
{
    const char *text = buf;
    unsigned index;
    if (fd != 1 && fd != 2) {
        errno = EBADF;
        return -1;
    }
#ifdef display_console_write
    if (fd == 1 && display_console_write(text, (int)count))
        return (int)count;
#endif
    for (index = 0; index < count; ++index)
        __chrout(text[index]);
    return (int)count;
}

int close(int fd)
{
    if (fd >= 0 && fd <= 2)
        return 0;
    errno = EBADF;
    return -1;
}

unsigned char __sysremove(const char *path)
{
    (void)path;
    return ENOENT;
}

unsigned char __osmaperrno(unsigned char code)
{
    return code;
}
