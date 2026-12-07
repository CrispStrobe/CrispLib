/* SPDX-License-Identifier: MIT */
/* Console-only stdio hooks for the LLVM-MOS Eater target. */
#include <errno.h>
#include <fcntl.h>
#include <unistd.h>

extern void __chrout(char value);

int write(int fd, const void *buf, unsigned count)
{
    const char *text = buf;
    unsigned index;
    if (fd != 1 && fd != 2) {
        errno = EBADF;
        return -1;
    }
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
