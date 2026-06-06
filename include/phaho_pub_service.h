#pragma once

#include <atomic>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <string>

#include <mqtt/async_client.h>

#include "pub_i_service.h"

// Paho发布端实现：直接对接Paho MQTT C++异步客户端
class phahoPubService : public pubIService {
public:
    explicit phahoPubService(const std::string& server, const std::string& userId);
    ~phahoPubService() override;

    bool connect() override;
    bool publish(const std::string& topic,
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
    void setOnDeliveryComplete(const std::function<void(const std::string&)>& cb);

private:
    class connectCallBack;
    class pubCallBack;
    class phahoPusbCallback;

    friend class connectCallBack;
    friend class pubCallBack;
    friend class phahoPusbCallback;

    mqtt::async_client client;                 // Paho异步客户端
    mqtt::connect_options connOpts;            // 连接参数
    std::atomic<bool> connectedFlag;           // 当前连接状态

    int maxConnectRetry;                       // 最大连接重试次数
    int maxPublishRetry;                       // 最大发布重试次数

    std::mutex callbackMutex;
    std::shared_ptr<connectCallBack> connectCb;
    std::map<std::string, std::shared_ptr<pubCallBack>> pubCbMap;
    std::shared_ptr<phahoPusbCallback> pahoCb;

    std::function<void()> onConnected;
    std::function<void(const std::string&)> onConnectionLost;
    std::function<void(const std::string&)> onDeliveryComplete;

    void erasePubCallback(const std::string& messageId);
};
