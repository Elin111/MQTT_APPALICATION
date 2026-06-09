#pragma once

#include <string>
#include "mqtt_types.h"

// 订阅端抽象接口
class subIService {
private:
    std::string server; // MQTT服务器地址
    std::string userId; // 客户端ID

protected:
    const std::string& getServer() const { return server; }
    const std::string& getUserId() const { return userId; }

public:
    subIService(const std::string& server_, const std::string& userId_)
        : server(server_), userId(userId_) {}
    virtual ~subIService() {}

    // 连接MQTT服务器
    virtual bool connect() = 0;

    // 订阅主题（保留参数形式与需求一致）
    virtual bool subscribe(const std::string& topic,
                           const std::string& payload,
                           int qos,
                           bool retain,
                           const std::string& messageId,
                           DeliverySuccessHandler onSuccess,
                           DeliveryFailureHandler onFailure) = 0;

    // 取消订阅（保留参数形式与需求一致）
    virtual bool unsubscribe(const std::string& topic,
                             const std::string& payload,
                             int qos,
                             bool retain,
                             const std::string& messageId,
                             DeliverySuccessHandler onSuccess,
                             DeliveryFailureHandler onFailure) = 0;
};
