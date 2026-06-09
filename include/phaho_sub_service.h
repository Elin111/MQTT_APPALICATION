#pragma once

#include <atomic>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <string>

#include <mqtt/async_client.h>

#include "sub_i_service.h"

// Paho订阅端实现：直接对接Paho MQTT C++异步客户端
class phahoSubService : public subIService {
public:
    explicit phahoSubService(const std::string& server, const std::string& userId);
    ~phahoSubService() override;

    bool connect() override;
    bool subscribe(const std::string& topic,
                   const std::string& payload,
                   int qos,
                   bool retain,
                   const std::string& messageId,
                   DeliverySuccessHandler onSuccess,
                   DeliveryFailureHandler onFailure) override;
    bool unsubscribe(const std::string& topic,
                     const std::string& payload,
                     int qos,
                     bool retain,
                     const std::string& messageId,
                     DeliverySuccessHandler onSuccess,
                     DeliveryFailureHandler onFailure) override;

    void disconnect();
    bool isConnected() const;

    // 事件回调：供应用层绑定
    void setOnConnected(const std::function<void()>& cb);
    void setOnConnectionLost(const std::function<void(const std::string&)>& cb);
    void setOnMessageArrived(const std::function<void(const mqttAssemblePacked&)>& cb);

private:
    class connectCallBack;
    class subCallBack;
    class phahoPusbCallback;

    friend class connectCallBack;
    friend class subCallBack;
    friend class phahoPusbCallback;

    mqtt::async_client client;                 // Paho异步客户端
    mqtt::connect_options connOpts;            // 连接参数
    std::atomic<bool> connectedFlag;           // 当前连接状态

    int maxConnectRetry;                       // 最大连接重试次数
    int maxSubscribeRetry;                     // 最大订阅/取消订阅重试次数

    std::mutex callbackMutex;
    std::shared_ptr<connectCallBack> connectCb;
    std::map<std::string, std::shared_ptr<subCallBack>> subCbMap;
    std::shared_ptr<phahoPusbCallback> pahoCb;

    std::function<void()> onConnected;
    std::function<void(const std::string&)> onConnectionLost;
    std::function<void(const mqttAssemblePacked&)> onMessageArrived;

    void eraseSubCallback(const std::string& messageId);
};
