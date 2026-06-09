#include "tuya_pub_service.h"
#include "tuya_cacert.h"
#include <chrono>
#include <cstring>
#include <iostream>

namespace {
constexpr int kTuyaOk = 0;
}

tuyaPubService::tuyaPubService(const std::string& host_,
                               const std::string& deviceId,
                               const std::string& deviceSecret_,
                               uint16_t port_,
                               uint32_t keepalive_,
                               uint32_t timeoutMs_)
    : pubIService(host_, deviceId),
      context(),
      host(host_),
      deviceSecret(deviceSecret_),
      port(port_),
      keepalive(keepalive_),
      timeoutMs(timeoutMs_),
      connectedFlag(false),
      inited(false),
      stopLoop(false) {
    std::memset(&context, 0, sizeof(context));
}

tuyaPubService::~tuyaPubService() {
    disconnect();
    if (inited.load()) {
        tuya_mqtt_deinit(&context);
        inited.store(false);
    }
}

bool tuyaPubService::initClient() {
    if (inited.load()) {
        return true;
    }

    tuya_mqtt_config_t config;
    std::memset(&config, 0, sizeof(config));
    config.host = host.c_str();
    config.port = port;
    config.device_id = getUserId().c_str();
    config.device_secret = deviceSecret.c_str();
    config.keepalive = keepalive;
    config.timeout_ms = timeoutMs;
    config.user_data = this;
    config.on_connected = &tuyaPubService::onConnectedThunk;
    config.on_disconnect = &tuyaPubService::onDisconnectThunk;
    config.on_messages = &tuyaPubService::onMessagesThunk;
    config.cacert = reinterpret_cast<const uint8_t*>(tuya_cacert_pem);
    config.cacert_len = sizeof(tuya_cacert_pem);

    int ret = tuya_mqtt_init(&context, &config);
    if (ret != kTuyaOk) {
        std::cerr << "[TuyaPub] init failed ret=" << ret << std::endl;
        return false;
    }

    inited.store(true);
    std::cout<< "[TuyaPub] init  ret=" << ret << std::endl;
    return true;
}

bool tuyaPubService::connect() {
    if (!initClient()) {
        return false;
    }

    int ret = tuya_mqtt_connect(&context);
    if (ret != kTuyaOk) {
        std::cerr << "[TuyaPub] connect failed ret=" << ret << std::endl;
        return false;
    }

    ensureLoopThread();//启用收包循环

    std::cout << "tuyaPubService connected" << std::endl;
    return true;
}

bool tuyaPubService::publish(const std::string& topic,
                             const std::string& payload,
                             int qos,
                             bool,
                             const std::string& messageId,
                             DeliverySuccessHandler onSuccess,
                             DeliveryFailureHandler onFailure) {
    //由外部的pub_service_application维护客户端状态
    // if (!connectedFlag.load()) {
    //     if (onFailure) {
    //         onFailure(messageId, "not connected");
    //     }
    //     return false;
    // }

    uint16_t msgid = mqtt_client_publish(context.mqtt_client,
                                         topic.c_str(),
                                         reinterpret_cast<const uint8_t*>(payload.data()),
                                         payload.size(),
                                         static_cast<uint8_t>(qos));
    if (msgid == 0) {
        if (onFailure) {
            onFailure(messageId, "publish failed");
        }
        return false;
    }

    if (onSuccess) {
        onSuccess(messageId);
    }

    std::function<void(const std::string&)> deliveryCb;
    {
        std::lock_guard<std::mutex> lk(callbackMutex);
        deliveryCb = onDeliveryComplete;
    }
    if (deliveryCb) {
        deliveryCb(messageId);
    }
    return true;
}

void tuyaPubService::disconnect() {
    stopLoop.store(true);
    if (loopThread.joinable()) {
        loopThread.join();
    }

    if (inited.load()) {
        tuya_mqtt_disconnect(&context);
    }
    connectedFlag.store(false);
}

bool tuyaPubService::isConnected() const {
    return connectedFlag.load();
}

void tuyaPubService::setOnConnected(const std::function<void()>& cb) {
    std::lock_guard<std::mutex> lk(callbackMutex);
    onConnected = cb;
}

void tuyaPubService::setOnConnectionLost(const std::function<void(const std::string&)>& cb) {
    std::lock_guard<std::mutex> lk(callbackMutex);
    onConnectionLost = cb;
}

void tuyaPubService::setOnDeliveryComplete(const std::function<void(const std::string&)>& cb) {
    std::lock_guard<std::mutex> lk(callbackMutex);
    onDeliveryComplete = cb;
}


void tuyaPubService::onConnectedThunk(tuya_mqtt_context_t*, void* user_data) {
    if (!user_data) {
        return;
    }
    static_cast<tuyaPubService*>(user_data)->handleConnected();
}

void tuyaPubService::onDisconnectThunk(tuya_mqtt_context_t*, void* user_data) {
    if (!user_data) {
        return;
    }
    static_cast<tuyaPubService*>(user_data)->handleDisconnected();
}

void tuyaPubService::onMessagesThunk(tuya_mqtt_context_t*, void*, const tuyalink_message_t*) {
}

void tuyaPubService::handleConnected() {
    connectedFlag.store(true);

    std::function<void()> cb;
    {
        std::lock_guard<std::mutex> lk(callbackMutex);
        cb = onConnected;
    }
    if (cb) {
        cb();
    }
}

void tuyaPubService::handleDisconnected() {
    connectedFlag.store(false);

    std::function<void(const std::string&)> cb;
    {
        std::lock_guard<std::mutex> lk(callbackMutex);
        cb = onConnectionLost;
    }
    if (cb) {
        cb("tuya disconnected");
    }
}

void tuyaPubService::ensureLoopThread() {
    if (loopThread.joinable()) {
        return;
    }
    stopLoop.store(false);
    loopThread = std::thread(&tuyaPubService::loopProc, this);
}

void tuyaPubService::loopProc() {
    while (!stopLoop.load()) {
        if (inited.load()) {
            tuya_mqtt_loop(&context);
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
}
