#include "tuya_sub_service.h"
#include "tuya_cacert.h"
#include <chrono>
#include <cstring>
#include <iostream>

namespace {
constexpr int kTuyaOk = 0;
}

tuyaSubService::tuyaSubService(const std::string& host_,
                               const std::string& deviceId,
                               const std::string& deviceSecret_,
                               uint16_t port_,
                               uint32_t keepalive_,
                               uint32_t timeoutMs_)
    : subIService(host_, deviceId),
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

tuyaSubService::~tuyaSubService() {
    disconnect();
    if (inited.load()) {
        tuya_mqtt_deinit(&context);
        inited.store(false);
    }
}

bool tuyaSubService::initClient() {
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
    config.on_connected = &tuyaSubService::onConnectedThunk;
    config.on_disconnect = &tuyaSubService::onDisconnectThunk;
    config.on_messages = &tuyaSubService::onMessagesThunk;
    config.cacert = reinterpret_cast<const uint8_t*>(tuya_cacert_pem);
    config.cacert_len = sizeof(tuya_cacert_pem);

    int ret = tuya_mqtt_init(&context, &config);
    if (ret != kTuyaOk) {
        std::cerr << "[TuyaSub] init failed ret=" << ret << std::endl;
        return false;
    }

    inited.store(true);
    return true;
}

bool tuyaSubService::connect() {
    if (!initClient()) {
        return false;
    }

    int ret = tuya_mqtt_connect(&context);
    if (ret != kTuyaOk) {
        std::cerr << "[TuyaSub] connect failed ret=" << ret << std::endl;
        return false;
    }

    ensureLoopThread();
    return true;
}

bool tuyaSubService::subscribe(const std::string& topic,
                               const std::string&,
                               int qos,
                               bool,
                               const std::string& messageId,
                               DeliverySuccessHandler onSuccess,
                               DeliveryFailureHandler onFailure) {
    if (!connectedFlag.load()) {
        if (onFailure) {
            onFailure(messageId, "not connected");
        }
        return false;
    }

    uint16_t msgid = mqtt_client_subscribe(context.mqtt_client, topic.c_str(), static_cast<uint8_t>(qos));
    if (msgid == 0) {
        if (onFailure) {
            onFailure(messageId, "subscribe failed");
        }
        return false;
    }

    if (onSuccess) {
        onSuccess(messageId);
    }
    return true;
}

bool tuyaSubService::unsubscribe(const std::string& topic,
                                 const std::string&,
                                 int qos,
                                 bool,
                                 const std::string& messageId,
                                 DeliverySuccessHandler onSuccess,
                                 DeliveryFailureHandler onFailure) {
    if (!connectedFlag.load()) {
        if (onFailure) {
            onFailure(messageId, "not connected");
        }
        return false;
    }

    uint16_t msgid = mqtt_client_unsubscribe(context.mqtt_client, topic.c_str(), static_cast<uint8_t>(qos));
    if (msgid == 0) {
        if (onFailure) {
            onFailure(messageId, "unsubscribe failed");
        }
        return false;
    }

    if (onSuccess) {
        onSuccess(messageId);
    }
    return true;
}

void tuyaSubService::disconnect() {
    stopLoop.store(true);
    if (loopThread.joinable()) {
        loopThread.join();
    }

    if (inited.load()) {
        tuya_mqtt_disconnect(&context);
    }
    connectedFlag.store(false);
}

bool tuyaSubService::isConnected() const {
    return connectedFlag.load();
}

void tuyaSubService::setOnConnected(const std::function<void()>& cb) {
    std::lock_guard<std::mutex> lk(callbackMutex);
    onConnected = cb;
}

void tuyaSubService::setOnConnectionLost(const std::function<void(const std::string&)>& cb) {
    std::lock_guard<std::mutex> lk(callbackMutex);
    onConnectionLost = cb;
}

void tuyaSubService::setOnMessageArrived(const std::function<void(const mqttAssemblePacked&)>& cb) {
    std::lock_guard<std::mutex> lk(callbackMutex);
    onMessageArrived = cb;
}



void tuyaSubService::onConnectedThunk(tuya_mqtt_context_t*, void* user_data) {
    if (!user_data) {
        return;
    }
    static_cast<tuyaSubService*>(user_data)->handleConnected();
}

void tuyaSubService::onDisconnectThunk(tuya_mqtt_context_t*, void* user_data) {
    if (!user_data) {
        return;
    }
    static_cast<tuyaSubService*>(user_data)->handleDisconnected();
}

void tuyaSubService::onMessagesThunk(tuya_mqtt_context_t*, void* user_data, const tuyalink_message_t* msg) {
    if (!user_data) {
        return;
    }
    static_cast<tuyaSubService*>(user_data)->handleMessage(msg);
}

void tuyaSubService::handleConnected() {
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

void tuyaSubService::handleDisconnected() {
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

void tuyaSubService::handleMessage(const tuyalink_message_t* msg) {
    if (!msg) {
        return;
    }

    mqttAssemblePacked pack;
    const std::string typeStr = THING_TYPE_ID2STR(msg->type);
    if (msg->device_id) {
        pack.topic = std::string("tylink/") + msg->device_id + "/" + typeStr;
    } else {
        pack.topic = typeStr;
    }
    pack.payload = msg->data_string ? msg->data_string : "";
    pack.createdAtMs = nowMs();

    std::function<void(const mqttAssemblePacked&)> cb;
    {
        std::lock_guard<std::mutex> lk(callbackMutex);
        cb = onMessageArrived;
    }
    if (cb) {
        cb(pack);
    }
}

void tuyaSubService::ensureLoopThread() {
    if (loopThread.joinable()) {
        return;
    }
    stopLoop.store(false);
    loopThread = std::thread(&tuyaSubService::loopProc, this);
}

void tuyaSubService::loopProc() {
    while (!stopLoop.load()) {
        if (inited.load()) {
            tuya_mqtt_loop(&context);
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
}
