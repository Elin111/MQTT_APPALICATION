#pragma once

#include <atomic>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <queue>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#include "sub_i_service.h"

// 订阅端应用服务：
// 1) 入站削峰(ingress队列)
// 2) 分发线程按设备ID取模路由
// 3) 多消费者并发处理
class subServiceAppalication{
public:
    explicit subServiceAppalication(const std::string& server,
                                    const std::string& userId,
                                    int clientCnt = 4,
                                    int maxReceive = 32,
                                    const std::string& backend = "paho",
                                    const std::string& tuyaDeviceSecret = "",
                                    uint16_t tuyaPort = 8883,
                                    uint32_t tuyaKeepalive = 60,
                                    uint32_t tuyaTimeoutMs = 2000);
    ~subServiceAppalication();

    bool start();
    void stop();

    bool connect();
    bool subscribe(const std::string& topic,
                   const std::string& payload,
                   int qos,
                   bool retain,
                   const std::string& messageId,
                   DeliverySuccessHandler onSuccess,
                   DeliveryFailureHandler onFailure);
    bool unsubscribe(const std::string& topic,
                     const std::string& payload,
                     int qos,
                     bool retain,
                     const std::string& messageId,
                     DeliverySuccessHandler onSuccess,
                     DeliveryFailureHandler onFailure);
    bool isConnected() const;

    int running;      // 启用标志：1运行，0停止（按需求保留int）
    int clientCnt;    // 订阅客户端数量
    int maxRecive;    // 每轮最大消费数（按需求字段名保留）

private:
    enum class ClientState {
        INIT,
        WAITING_CONNECT,
        CONNECTED,
        DISCONNECTING,
        DISCONNECTED
    };

    enum class TopicState {
        NONE,
        PENDING,
        SUBSCRIBED,
        FAILED
    };

    enum class CtrlEventType {
        CONNECT,
        CONNECTED,
        CONNECT_FAILED,
        CONNECTION_LOST,
        DISCONNECT,
        SUBSCRIBE,
        UNSUBSCRIBE,
        STOP
    };

    struct SubscribeTask {
        std::string topic;
        std::string payload;
        int qos = 0;
        bool retain = false;
        std::string messageId;
        DeliverySuccessHandler onSuccess;
        DeliveryFailureHandler onFailure;
    };

    struct CtrlEvent {
        CtrlEventType type = CtrlEventType::CONNECT;
        std::string reason;
        SubscribeTask task;
    };

    std::shared_ptr<subIService> mqttService;
    std::string backend;

    std::queue<mqttAssemblePacked> ingressMsgQueue; // 入站削峰队列
    std::mutex ingressMutex;
    std::condition_variable ingressCv;

    std::thread dispatcherThread;                 // 分发线程

    std::vector<std::queue<mqttPacked>> subMsgQueue;           // 每个worker各自队列
    std::vector<std::unique_ptr<std::mutex>> subMsgQueueMutex; // 每个队列独立锁
    std::vector<std::unique_ptr<std::condition_variable>> workerCv;
    std::vector<std::thread> workerThread;                     // 多消费者线程

    std::thread ctrlThread;
    std::queue<CtrlEvent> ctrlEventQueue;
    std::mutex ctrlMutex;
    std::condition_variable ctrlCv;
    std::atomic<ClientState> clientState;
    int reconnectIntervalMs;

    std::unordered_map<std::string, TopicState> topicStateMap;
    std::mutex topicStateMutex;

    std::atomic<bool> stopping;

    void dispatcherLoop();
    void workerLoop(int index);
    void ctrlLoop();

    std::string extractBizKey(const std::string& payload, const std::string& topic) const;
    void clearAllQueues();
    void enqueueCtrlEvent(const CtrlEvent& event);
};
