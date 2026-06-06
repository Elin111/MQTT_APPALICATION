#include "pub_service_appalication.h"

#include <chrono>
#include <iostream>
#include <thread>

class TestPub {
public:
    static int main() {
        const std::string server = "tcp://127.0.0.1:1883";
        const std::string userId = "pub-client-001";

        PubServiceAppalication app(server, userId);
        app.start();

        std::this_thread::sleep_for(std::chrono::seconds(1));

        auto onSuccess = [](const std::string& mid) {
            std::cout << "[TestPub] 发布成功: " << mid << std::endl;
        };

        auto onFailure = [](const std::string& mid, const std::string& reason) {
            std::cerr << "[TestPub] 发布失败: " << mid << ", reason=" << reason << std::endl;
        };

        app.publish("demo/qos0", "deviceId=d1001;temp=22.1", 0, false, "msg-q0-1", onSuccess, onFailure);
        app.publish("demo/qos1", "deviceId=d1002;temp=23.2", 1, false, "msg-q1-1", onSuccess, onFailure);
        app.publish("demo/qos2", "deviceId=d1003;temp=24.3", 2, false, "msg-q2-1", onSuccess, onFailure);

        std::this_thread::sleep_for(std::chrono::seconds(5));
        app.stop();
        return 0;
    }
};

int main() {
    return TestPub::main();
}
