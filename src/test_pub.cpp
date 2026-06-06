#include "pub_service_appalication.h"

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

class TestPub {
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
            userId = envOrDefault("PAHO_CLIENT_ID", "pub-client-001");
        }

        if (backend == "tuya" && (userId.empty() || tuyaSecret.empty())) {
            std::cerr << "[TestPub] 请设置 TUYA_DEVICE_ID / TUYA_DEVICE_SECRET 环境变量" << std::endl;
            return 1;
        }

        PubServiceAppalication app(server,
                                   userId,
                                   64,
                                   10000,
                                   5000,
                                   3,
                                   backend,
                                   tuyaSecret,
                                   static_cast<uint16_t>(std::stoi(envOrDefault("TUYA_PORT", "8883"))),
                                   static_cast<uint32_t>(std::stoi(envOrDefault("TUYA_KEEPALIVE", "60"))),
                                   static_cast<uint32_t>(std::stoi(envOrDefault("TUYA_TIMEOUT_MS", "2000"))));
        app.start();

        std::this_thread::sleep_for(std::chrono::seconds(1));

        auto onSuccess = [](const std::string& mid) {
            std::cout << "[TestPub] 发布成功: " << mid << std::endl;
        };

        auto onFailure = [](const std::string& mid, const std::string& reason) {
            std::cerr << "[TestPub] 发布失败: " << mid << ", reason=" << reason << std::endl;
        };

        if (backend == "tuya") {
            const std::string topic = "tylink/" + userId + "/thing/property/report";
            app.publish(topic,
                        "{\"msgId\":\"1001\",\"time\":1717600000000,\"sys\":{\"ack\":1},\"data\":{\"temp\":{\"value\":22.1,\"time\":1717600000000}}}",
                        1,
                        false,
                        "tuya-msg-1",
                        onSuccess,
                        onFailure);
        } else {
            app.publish("demo/qos0", "deviceId=d1001;temp=22.1", 0, false, "msg-q0-1", onSuccess, onFailure);
            app.publish("demo/qos1", "deviceId=d1002;temp=23.2", 1, false, "msg-q1-1", onSuccess, onFailure);
            app.publish("demo/qos2", "deviceId=d1003;temp=24.3", 2, false, "msg-q2-1", onSuccess, onFailure);
        }

        std::this_thread::sleep_for(std::chrono::seconds(5));
        app.stop();
        return 0;
    }
};

int main(int argc, char** argv) {
    return TestPub::main(argc, argv);
}
