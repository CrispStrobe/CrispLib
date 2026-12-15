/* SPDX-License-Identifier: MIT */
extern void clstep(int phase);

void clbstep(const int *phase) { clstep(*phase); }
extern void clreport(int status);

void clbreport(const int *status) { clreport(*status); }
