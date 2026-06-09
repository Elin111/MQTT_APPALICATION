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
            server = (argc > 2 && argv[2]) ? argv[2] : envOrDefault("TUYA_HOST", "m1.tuyacn.com");
            userId = (argc > 3 && argv[3]) ? argv[3] : envOrDefault("TUYA_DEVICE_ID", "");
            tuyaSecret = (argc > 4 && argv[4]) ? argv[4] : envOrDefault("TUYA_DEVICE_SECRET", "");
        } else {
            backend = "paho";
            server = (argc > 2 && argv[2]) ? argv[2] : envOrDefault("PAHO_SERVER", "tcp://127.0.0.1:1883");
            userId = (argc > 3 && argv[3]) ? argv[3] : envOrDefault("PAHO_CLIENT_ID", "pub-client-001");
        }

        if (backend == "tuya" && (userId.empty() || tuyaSecret.empty())) {
            std::cerr << "[TestPub] 请传入: tuyaHost deviceId deviceSecret (或设置 TUYA_DEVICE_ID / TUYA_DEVICE_SECRET)" << std::endl;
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

        int waited = 0;
        while (!app.isConnected() && waited < 50) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1000));
            ++waited;
        }

        if (!app.isConnected()) {
            std::cerr << "[TestPub] 客户端未连接，跳过发布" << std::endl;
            app.stop();
            return 2;
        }

        auto onSuccess = [](const std::string& mid) {
            std::cout << "[TestPub] 发布成功: " << mid << std::endl;
        };

        auto onFailure = [](const std::string& mid, const std::string& reason) {
            std::cerr << "[TestPub] 发布失败: " << mid << ", reason=" << reason << std::endl;
        };

        //"{\"msgId\":\"1001\",\"time\":1717600000000,\"sys\":{\"ack\":1},\"data\":{\"temp_value\":{\"value\":99,\"time\":1717600000000}}}",
        if (backend == "tuya") {
            const std::string topic = "tylink/" + userId + "/thing/property/report";
            if (app.isConnected()) {
                app.publish(topic,
                    "{\"msgId\":\"1001\",\"time\":1717600000000,\"sys\":{\"ack\":1},\"data\":{\"temp_value\":{\"value\":75,\"time\":1717600000000}, \"battery_percentage\":{\"value\":74,\"time\":1717600000000}}}",
                            
                            1,
                            false,
                            "tuya-msg-1",
                            onSuccess,
                            onFailure);
            }
        } else {
            if (app.isConnected()) {
                app.publish("demo/qos0", "deviceId=d1001;temp=22.1", 0, false, "msg-q0-1", onSuccess, onFailure);
            }
            if (app.isConnected()) {
                app.publish("demo/qos1", "deviceId=d1002;temp=23.2", 1, false, "msg-q1-1", onSuccess, onFailure);
            }
            if (app.isConnected()) {
                app.publish("demo/qos2", "deviceId=d1003;temp=24.3", 2, false, "msg-q2-1", onSuccess, onFailure);
            }
        }

        std::this_thread::sleep_for(std::chrono::seconds(10000));
        //app.stop();
        return 0;
    }
};

int main(int argc, char** argv) {
    return TestPub::main(argc, argv);
}
