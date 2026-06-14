# CMakeLists.txt (dentro da pasta main)

idf_component_register(
    SRCS
        "esp_zigbee_gateway.c"
    INCLUDE_DIRS
        "."
        "${CMAKE_CURRENT_LIST_DIR}/../managed_components/espressif__esp-zigbee-lib/include"
        "${CMAKE_CURRENT_LIST_DIR}/../managed_components/espressif__esp-zboss-lib/include"
    REQUIRES
        espressif__esp-zigbee-lib
        espressif__esp-zboss-lib
        driver
        esp_timer
        esp_wifi
        nvs_flash
        esp_event
        log
        mqtt        
)