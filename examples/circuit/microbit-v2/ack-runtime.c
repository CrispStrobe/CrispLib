/* SPDX-License-Identifier: MIT */
void microbit_startup(void) {}
void _exit(int status) { (void)status; for (;;) {} }
void _hlt(int status) { _exit(status); }

#ifdef ACK_BASIC
int _errsym, _erlsym;
void _ini_trp(void) {}
void _goto_err(void) { _exit(1); }
void _setchan(int channel) { if (channel != 0 && channel != -1) _exit(1); }
#else
void _ini(char **args, int count, void *files, void *main_frame)
{
    (void)args;
    (void)count;
    (void)files;
    (void)main_frame;
}
#endif
