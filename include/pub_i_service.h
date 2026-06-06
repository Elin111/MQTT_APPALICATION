#pragma once

#include <string>
#include "mqtt_types.h"

// 发布端抽象接口
class pubIService {
private:
    std::string server; // MQTT服务器地址
    std::string userId; // 客户端ID

protected:
    const std::string& getServer() const { return server; }
    const std::string& getUserId() const { return userId; }

public:
    pubIService(const std::string& server_, const std::string& userId_)
        : server(server_), userId(userId_) {}
    virtual ~pubIService() {}

    // 连接MQTT服务器
    virtual bool connect() = 0;

    // 发布消息
    virtual bool publish(const std::string& topic,
                         const std::string& payload,
                         int qos,
                         bool retain,
                         const std::string& messageId,
                         DeliverySuccessHandler onSuccess,
                         DeliveryFailureHandler onFailure) = 0;
};
