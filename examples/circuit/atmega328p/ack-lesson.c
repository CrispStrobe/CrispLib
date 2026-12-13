/* SPDX-License-Identifier: MIT */
extern void clreport(int status);

void clbreport(const int *status) { clreport(*status); }
