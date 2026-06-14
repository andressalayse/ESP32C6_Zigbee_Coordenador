# Distributed under the OSI-approved BSD 3-Clause License.  See accompanying
# file Copyright.txt or https://cmake.org/licensing for details.

cmake_minimum_required(VERSION 3.5)

file(MAKE_DIRECTORY
  "F:/Espressif/frameworks/esp-idf-v5.3.1/components/bootloader/subproject"
  "F:/workspace2/ESP32C6_Zigbee_Coordenador/build/bootloader"
  "F:/workspace2/ESP32C6_Zigbee_Coordenador/build/bootloader-prefix"
  "F:/workspace2/ESP32C6_Zigbee_Coordenador/build/bootloader-prefix/tmp"
  "F:/workspace2/ESP32C6_Zigbee_Coordenador/build/bootloader-prefix/src/bootloader-stamp"
  "F:/workspace2/ESP32C6_Zigbee_Coordenador/build/bootloader-prefix/src"
  "F:/workspace2/ESP32C6_Zigbee_Coordenador/build/bootloader-prefix/src/bootloader-stamp"
)

set(configSubDirs )
foreach(subDir IN LISTS configSubDirs)
    file(MAKE_DIRECTORY "F:/workspace2/ESP32C6_Zigbee_Coordenador/build/bootloader-prefix/src/bootloader-stamp/${subDir}")
endforeach()
if(cfgdir)
  file(MAKE_DIRECTORY "F:/workspace2/ESP32C6_Zigbee_Coordenador/build/bootloader-prefix/src/bootloader-stamp${cfgdir}") # cfgdir has leading slash
endif()
