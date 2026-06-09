#pragma once

#include <atomic>
#include <cstdint>
#include <functional>
#include <mutex>
#include <string>
#include <thread>

#include "pub_i_service.h"

extern "C" {
#include "tuyalink_core.h"
}

class tuyaPubService : public pubIService {
public:
    explicit tuyaPubService(const std::string& host,
                            const std::string& deviceId,
                            const std::string& deviceSecret,
                            uint16_t port = 8883,
                            uint32_t keepalive = 60,
                            uint32_t timeoutMs = 2000);
    ~tuyaPubService() override;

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

    void setOnConnected(const std::function<void()>& cb);
    void setOnConnectionLost(const std::function<void(const std::string&)>& cb);
    void setOnDeliveryComplete(const std::function<void(const std::string&)>& cb);
    
private:
    static void onConnectedThunk(tuya_mqtt_context_t* context, void* user_data);
    static void onDisconnectThunk(tuya_mqtt_context_t* context, void* user_data);
    static void onMessagesThunk(tuya_mqtt_context_t* context, void* user_data, const tuyalink_message_t* msg);

    void handleConnected();
    void handleDisconnected();
    bool initClient();
    void ensureLoopThread();
    void loopProc();

    tuya_mqtt_context_t context;
    std::string host;
    std::string deviceSecret;
    uint16_t port;
    uint32_t keepalive;
    uint32_t timeoutMs;

    std::atomic<bool> connectedFlag;
    std::atomic<bool> inited;
    std::atomic<bool> stopLoop;
    std::thread loopThread;

    std::mutex callbackMutex;
    std::function<void()> onConnected;
    std::function<void(const std::string&)> onConnectionLost;
    std::function<void(const std::string&)> onDeliveryComplete;
};
