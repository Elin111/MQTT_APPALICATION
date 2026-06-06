cmake_minimum_required(VERSION 3.10)
project(testMqtt CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

include_directories(${CMAKE_CURRENT_SOURCE_DIR}/include)

find_package(Threads REQUIRED)

add_library(mqtt_core
    src/phaho_pub_service.cpp
    src/phaho_sub_service.cpp
    src/pub_service_appalication.cpp
    src/sub_service_appalication.cpp
)

target_link_libraries(mqtt_core
    Threads::Threads
    paho-mqttpp3
    paho-mqtt3as
)

add_executable(TestPub src/test_pub.cpp)
target_link_libraries(TestPub mqtt_core)

add_executable(TestSub src/test_sub.cpp)
target_link_libraries(TestSub mqtt_core)
