#include "sub_service_appalication.h"

#include <chrono>
#include <iostream>
#include <thread>

class TestSub {
public:
    static int main() {
        const std::string server = "tcp://127.0.0.1:1883";
        const std::string userId = "sub-client-001";

        subServiceAppalication app(server, userId, 4, 16);
        app.start();

        std::this_thread::sleep_for(std::chrono::seconds(1));

        auto onSuccess = [](const std::string& mid) {
            std::cout << "[TestSub] 订阅成功: " << mid << std::endl;
        };

        auto onFailure = [](const std::string& mid, const std::string& reason) {
            std::cerr << "[TestSub] 订阅失败: " << mid << ", reason=" << reason << std::endl;
        };

        app.subscribe("demo/#", "", 1, false, "sub-001", onSuccess, onFailure);

        std::cout << "[TestSub] 已启动，等待消息..." << std::endl;
        std::this_thread::sleep_for(std::chrono::seconds(60));

        app.stop();
        return 0;
    }
};

int main() {
    return TestSub::main();
}
