#pragma once

#include <cstdint>
#include <functional>
#include <string>
#include <chrono>

// QoS等级定义
// QOS0: 至多一次
// QOS1: 至少一次
// QOS2: 仅一次
enum class QosLevel {
    QOS0 = 0,
    QOS1 = 1,
    QOS2 = 2
};

// 发布/订阅成功回调：参数为messageId
using DeliverySuccessHandler = std::function<void(const std::string&)>;

// 发布/订阅失败回调：参数为messageId、失败原因
using DeliveryFailureHandler = std::function<void(const std::string&, const std::string&)>;

// 发布与订阅解析后的统一消息节点
class mqttPacked {
public:
    std::string messageId;     // 消息ID
    std::string topic;         // 主题
    QosLevel qos = QosLevel::QOS0; // QoS等级
    bool retain = false;       // 是否保留消息
    std::string bizKey;        // 业务键(可放设备ID)
    int64_t createdAtMs = 0;   // 创建时间戳(ms)
    std::string payload;       // 载荷
};

// 订阅端入站暂存消息节点(原始组装态)
class mqttAssemblePacked {
public:
    std::string topic;         // 主题
    int64_t createdAtMs = 0;   // 接收时间戳(ms)
    std::string payload;       // 载荷
};

inline int64_t nowMs() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               std::chrono::system_clock::now().time_since_epoch())
        .count();
}
