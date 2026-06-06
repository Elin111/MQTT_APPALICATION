#include "sub_service_appalication.h"

#include <chrono>
#include <cstdlib>
#include <iostream>
#include <string>
#include <thread>

namespace {
std::string envOrDefault(const char* key, const std::string& defVal) {
    const char* val = std::getenv(key);
    if (!val) {
        return defVal;
    }
    return std::string(val);
}
}

class TestSub {
public:
    static int main(int argc, char** argv) {
        std::string backend = "paho";
        if (argc > 1 && argv[1]) {
            backend = argv[1];
        }

        std::string server;
        std::string userId;
        std::string tuyaSecret;

        if (backend == "tuya") {
            server = envOrDefault("TUYA_HOST", "m1.tuyacn.com");
            userId = envOrDefault("TUYA_DEVICE_ID", "");
            tuyaSecret = envOrDefault("TUYA_DEVICE_SECRET", "");
        } else {
            backend = "paho";
            server = envOrDefault("PAHO_SERVER", "tcp://127.0.0.1:1883");
            userId = envOrDefault("PAHO_CLIENT_ID", "sub-client-001");
        }

        if (backend == "tuya" && (userId.empty() || tuyaSecret.empty())) {
            std::cerr << "[TestSub] 请设置 TUYA_DEVICE_ID / TUYA_DEVICE_SECRET 环境变量" << std::endl;
            return 1;
        }

        subServiceAppalication app(server,
                                   userId,
                                   4,
                                   16,
                                   backend,
                                   tuyaSecret,
                                   static_cast<uint16_t>(std::stoi(envOrDefault("TUYA_PORT", "8883"))),
                                   static_cast<uint32_t>(std::stoi(envOrDefault("TUYA_KEEPALIVE", "60"))),
                                   static_cast<uint32_t>(std::stoi(envOrDefault("TUYA_TIMEOUT_MS", "2000"))));
        app.start();

        std::this_thread::sleep_for(std::chrono::seconds(1));

        auto onSuccess = [](const std::string& mid) {
            std::cout << "[TestSub] 订阅成功: " << mid << std::endl;
        };

        auto onFailure = [](const std::string& mid, const std::string& reason) {
            std::cerr << "[TestSub] 订阅失败: " << mid << ", reason=" << reason << std::endl;
        };

        if (backend == "tuya") {
            app.subscribe("tylink/" + userId + "/#", "", 1, false, "sub-tuya-001", onSuccess, onFailure);
        } else {
            app.subscribe("demo/#", "", 1, false, "sub-001", onSuccess, onFailure);
        }

        std::cout << "[TestSub] 已启动，等待消息..." << std::endl;
        std::this_thread::sleep_for(std::chrono::seconds(60));

        app.stop();
        return 0;
    }
};

int main(int argc, char** argv) {
    return TestSub::main(argc, argv);
}
