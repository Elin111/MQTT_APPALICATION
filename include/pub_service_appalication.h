#pragma once

#include <atomic>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <mutex>
#include <queue>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#include "pub_i_service.h"

// 发布端应用服务：
// 1) 管理连接生命周期
// 2) 多生产者-单消费者异步发送
// 3) 超时老化与重试
class PubServiceAppalication{
public:
    explicit PubServiceAppalication(const std::string& server,
                                    const std::string& userId,
                                    int maxInflight = 64,
                                    std::size_t maxQueueSize = 10000,
                                    int retryTimeoutMs = 5000,
                                    int maxRetry = 3,
                                    const std::string& backend = "paho",
                                    const std::string& tuyaDeviceSecret = "",
                                    uint16_t tuyaPort = 8883,
                                    uint32_t tuyaKeepalive = 60,
                                    uint32_t tuyaTimeoutMs = 2000);
    ~PubServiceAppalication();

    bool start();
    void stop();

    bool connect();
    bool publish(const std::string& topic,
                 const std::string& payload,
                 int qos,
                 bool retain,
                 const std::string& messageId,
                 DeliverySuccessHandler onSuccess,
                 DeliveryFailureHandler onFailure);
    bool isConnected() const;

    int running; // 启用标志：1运行，0停止（按需求保留int）

private:
    enum class ClientState {
        INIT,
        WAITING_CONNECT,
        CONNECTED,
        DISCONNECTING,
        DISCONNECTED
    };

    enum class CtrlEventType {
        CONNECT,
        CONNECTED,
        CONNECT_FAILED,
        CONNECTION_LOST,
        DISCONNECT,
        STOP
    };

    struct CtrlEvent {
        CtrlEventType type = CtrlEventType::CONNECT;
        std::string reason;
    };

    struct PublishTask {
        mqttPacked msg;
        DeliverySuccessHandler onSuccess;
        DeliveryFailureHandler onFailure;
    };

    struct RetryNode {
        mqttPacked msg;
        DeliverySuccessHandler onSuccess;
        DeliveryFailureHandler onFailure;
        int retryCount = 0;
        int64_t lastSendAtMs = 0;
    };

    std::shared_ptr<pubIService> mqttService;
    std::string backend;

    std::thread pubThread;                 // 单消费者发送线程
    std::queue<PublishTask> pubMsgQueue;   // 待发送队列
    std::mutex pubMsgQueueMutex;
    std::condition_variable pubCv;
    int maxnflight;                        // 飞行窗口
    std::size_t maxQueue;                  // 背压阈值

    std::unordered_map<std::string, RetryNode> retryMsgQueue; // 已发待ACK消息
    std::thread retryThread;               // 超时轮询线程
    std::mutex retryMutex;

    std::thread ctrlThread;
    std::queue<CtrlEvent> ctrlEventQueue;
    std::mutex ctrlMutex;
    std::condition_variable ctrlCv;
    std::atomic<ClientState> clientState;
    int reconnectIntervalMs;

    std::atomic<bool> stopping;
    int retryTimeoutMs;
    int maxRetryTimes;

    void pubLoop();
    void retryLoop();
    void ctrlLoop();

    bool enqueueOne(const PublishTask& task);
    void markDelivered(const std::string& messageId);
    void clearAllQueues();
    void enqueueCtrlEvent(CtrlEventType type, const std::string& reason = "");
};
