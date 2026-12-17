# SPDX-License-Identifier: MIT
cmake_minimum_required(VERSION 3.13)
include("${PICO_SDK_PATH}/external/pico_sdk_import.cmake")
set(PICO_BOARD pico CACHE STRING "Pico SDK board")
project(crisplib_pico_i2c C CXX ASM)
set(CMAKE_C_STANDARD 11)
set(CMAKE_C_STANDARD_REQUIRED ON)
pico_sdk_init()
if(DEFINED ACK_IMAGE)
    add_executable(crisplib_pico_i2c ack-pico2-host.c "${ACK_IMAGE}")
    target_link_libraries(crisplib_pico_i2c PRIVATE pico_stdlib)
    target_link_options(crisplib_pico_i2c PRIVATE "LINKER:--section-start=.ack_payload=0x10010000")
    pico_enable_stdio_uart(crisplib_pico_i2c 1)
    pico_enable_stdio_usb(crisplib_pico_i2c 0)
    pico_add_extra_outputs(crisplib_pico_i2c)
    return()
endif()
option(CIRCUIT_MAX7219_PAIR "Include the paired MAX7219 commands" OFF)
option(CIRCUIT_GPIO_ONLY "Skip I2C setup for the GPIO and motor example" OFF)
option(CIRCUIT_OLED "Include the buffered OLED and console helpers" OFF)
option(CIRCUIT_LCD20 "Include the HD44780 string and console helpers" OFF)

get_filename_component(CRISPLIB "${CMAKE_CURRENT_LIST_DIR}/../../.." ABSOLUTE)
add_executable(crisplib_pico_i2c main.c "${PROGRAM_C}"
    "${CRISPLIB}/c/core/circuit_devices.c"
    "${CRISPLIB}/c/core/circuit_api.c"
    "${CRISPLIB}/c/core/circuit_text.c"
    "${CRISPLIB}/c/core/gpio.c"
    "${CRISPLIB}/c/core/l293d_circuit.c"
    "${CRISPLIB}/c/core/spi_peripherals.c"
    "${CRISPLIB}/c/core/i2c_gpio.c"
    "${CRISPLIB}/c/core/pcf8574.c"
    "${CRISPLIB}/c/core/hd44780.c"
    "${CRISPLIB}/c/core/i2c_peripherals.c"
    "${CRISPLIB}/c/core/i2c_sensors.c"
    "${CRISPLIB}/c/ports/rp2040/i2c.c"
    "${CRISPLIB}/c/ports/rp2040/spi_gpio.c"
    "${CRISPLIB}/c/ports/rp2040/gpio_circuit.c"
    "${CRISPLIB}/c/ports/rp2040/servo.c"
    "${CRISPLIB}/c/ports/rp2040/i2c_circuit.c")
set_source_files_properties("${PROGRAM_C}" PROPERTIES COMPILE_DEFINITIONS "main=crisp_i2c_program")
target_compile_definitions(crisplib_pico_i2c PRIVATE CRISP_BMP280_FIXED32=1 CRISP_RP2040_L293D=1)
if(PICO_PLATFORM MATCHES "^rp2350")
    target_compile_definitions(crisplib_pico_i2c PRIVATE CRISP_RP2350_SDK=1)
endif()
if(CIRCUIT_MAX7219_PAIR)
    target_compile_definitions(crisplib_pico_i2c PRIVATE CRISP_MAX7219_PAIR=1)
endif()
if(CIRCUIT_GPIO_ONLY)
    target_compile_definitions(crisplib_pico_i2c PRIVATE CRISP_CIRCUIT_GPIO_ONLY=1)
endif()
if(CIRCUIT_LCD20)
    target_sources(crisplib_pico_i2c PRIVATE "lcd-stdio.c" "${CRISPLIB}/c/core/lcd_circuit.c")
    target_compile_definitions(crisplib_pico_i2c PRIVATE CRISP_RP2040_LCD_STDOUT=1)
endif()
if(CIRCUIT_OLED)
    target_sources(crisplib_pico_i2c PRIVATE "lcd-stdio.c" "${CRISPLIB}/c/core/ssd1306_canvas.c" "${CRISPLIB}/c/core/ssd1306_circuit.c")
    target_compile_definitions(crisplib_pico_i2c PRIVATE CRISP_RP2040_OLED=1 CRISP_RP2040_OLED_STDOUT=1)
endif()
target_include_directories(crisplib_pico_i2c PRIVATE "${CRISPLIB}" "${CRISPLIB}/include")
target_link_libraries(crisplib_pico_i2c PRIVATE pico_stdlib)
pico_enable_stdio_uart(crisplib_pico_i2c 1)
pico_enable_stdio_usb(crisplib_pico_i2c 0)
pico_add_extra_outputs(crisplib_pico_i2c)
