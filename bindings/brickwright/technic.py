# SPDX-License-Identifier: MIT
def technic_frame(axes):
    if len(axes) not in (4, 5) or any(type(value) is not int or abs(value) > 7 for value in axes):
        raise ValueError("expected four or five integer axes from -7 to 7")
    return "TD" + "".join(chr(72 + value) for value in axes) + "\n"
