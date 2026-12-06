REM SPDX-License-Identifier: MIT
DEF FNclpcfaddress(straps%, variant%)
IF straps% < 0 OR straps% > 7 OR variant% < 0 OR variant% > 1 THEN =-1
=32 + variant% * 24 + straps%

DEF FNclpcfwrite(pins%, address%, octet%)
IF pins% < 0 OR pins% > 65535 OR octet% < 0 OR octet% > 255 THEN =-1
IF NOT FNclpcfvalid(address%) THEN =-1
=FNi2cWrite(pins%, address% * 256 + octet%)

DEF FNclpcfread(pins%, address%)
IF pins% < 0 OR pins% > 65535 THEN =-1
IF NOT FNclpcfvalid(address%) THEN =-1
=FNi2cRead(pins%, address%)

DEF FNclpcfvalid(address%)
=(address% >= 32 AND address% <= 39) OR (address% >= 56 AND address% <= 63)
