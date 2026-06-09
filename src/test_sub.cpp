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
            server = (argc > 2 && argv[2]) ? argv[2] : envOrDefault("TUYA_HOST", "m1.tuyacn.com");
            userId = (argc > 3 && argv[3]) ? argv[3] : envOrDefault("TUYA_DEVICE_ID", "");
            tuyaSecret = (argc > 4 && argv[4]) ? argv[4] : envOrDefault("TUYA_DEVICE_SECRET", "");
        } else {
            backend = "paho";
            server = (argc > 2 && argv[2]) ? argv[2] : envOrDefault("PAHO_SERVER", "tcp://127.0.0.1:1883");
            userId = (argc > 3 && argv[3]) ? argv[3] : envOrDefault("PAHO_CLIENT_ID", "sub-client-001");
        }

        if (backend == "tuya" && (userId.empty() || tuyaSecret.empty())) {
            std::cerr << "[TestSub] 请传入: tuyaHost deviceId deviceSecret (或设置 TUYA_DEVICE_ID / TUYA_DEVICE_SECRET)" << std::endl;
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

        int waited = 0;
        while (!app.isConnected() && waited < 50) {
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
            ++waited;
        }

        auto onSuccess = [](const std::string& mid) {
            std::cout << "[TestSub] 订阅成功: " << mid << std::endl;
        };

        auto onFailure = [](const std::string& mid, const std::string& reason) {
            std::cerr << "[TestSub] 订阅失败: " << mid << ", reason=" << reason << std::endl;
        };

        if (!app.isConnected()) {
            std::cerr << "[TestSub] 客户端未连接，跳过订阅" << std::endl;
            app.stop();
            return 2;
        }

        std::string topic;
        if (backend == "tuya") {
            topic = "tylink/" + userId + "/#";
            if (app.isConnected()) {
                app.subscribe(topic, "", 1, false, "sub-tuya-001", onSuccess, onFailure);
            }
            if (app.isConnected()) {
                app.subscribe(topic, "", 1, false, "sub-tuya-dup", onSuccess, onFailure);
            }
        } else {
            topic = "demo/#";
            if (app.isConnected()) {
                app.subscribe(topic, "", 1, false, "sub-001", onSuccess, onFailure);
            }
            if (app.isConnected()) {
                app.subscribe(topic, "", 1, false, "sub-dup", onSuccess, onFailure);
            }
        }

        std::cout << "[TestSub] 已启动，等待消息..." << std::endl;
        std::this_thread::sleep_for(std::chrono::seconds(10));

        if (app.isConnected()) {
            app.unsubscribe(topic, "", 1, false, "unsub-001", onSuccess, onFailure);
        }

        std::this_thread::sleep_for(std::chrono::seconds(2));
        app.stop();
        return 0;
    }
};

int main(int argc, char** argv) {
    return TestSub::main(argc, argv);
}
