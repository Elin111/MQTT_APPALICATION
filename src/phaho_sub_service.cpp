#include "phaho_sub_service.h"

#include <chrono>
#include <iostream>
#include <thread>

namespace {
constexpr int kConnectTimeoutSec = 10;
}

class phahoSubService::connectCallBack : public virtual mqtt::iaction_listener {
public:
    connectCallBack(phahoSubService& owner, int retry) : svc(owner), retryCnt(retry) {}

    void on_failure(const mqtt::token&) override {
        std::cerr << "[Sub][Connect] 连接失败，重试次数: " << retryCnt << std::endl;
        if (retryCnt < svc.maxConnectRetry) {
            std::this_thread::sleep_for(std::chrono::milliseconds(500));
            svc.connectCb = std::make_shared<connectCallBack>(svc, retryCnt + 1);
            try {
                svc.client.connect(svc.connOpts, nullptr, *svc.connectCb);
            } catch (const mqtt::exception& e) {
                std::cerr << "[Sub][Connect] 重连异常: " << e.what() << std::endl;
            }
        }
    }

    void on_success(const mqtt::token&) override {
        svc.connectedFlag.store(true);
        std::cout << "[Sub][Connect] 连接成功" << std::endl;
        if (svc.onConnected) {
            svc.onConnected();
        }
    }

private:
    phahoSubService& svc;
    int retryCnt;
};

class phahoSubService::subCallBack : public virtual mqtt::iaction_listener {
public:
    subCallBack(phahoSubService& owner,
                std::string mid,
                std::string t,
                int q,
                DeliverySuccessHandler ok,
                DeliveryFailureHandler fail,
                int retry)
        : svc(owner),
          messageId(std::move(mid)),
          topic(std::move(t)),
          qos(q),
          onSuccess(std::move(ok)),
          onFailure(std::move(fail)),
          retryCnt(retry) {}

    void on_failure(const mqtt::token&) override {
        std::cerr << "[Sub][Subscribe] 订阅失败, messageId=" << messageId
                  << ", retry=" << retryCnt << std::endl;
        if (retryCnt < svc.maxSubscribeRetry) {
            auto next = std::make_shared<subCallBack>(svc,
                                                      messageId,
                                                      topic,
                                                      qos,
                                                      onSuccess,
                                                      onFailure,
                                                      retryCnt + 1);
            {
                std::lock_guard<std::mutex> lk(svc.callbackMutex);
                svc.subCbMap[messageId] = next;
            }
            try {
                svc.client.subscribe(topic, qos, nullptr, *next);
                return;
            } catch (const mqtt::exception& e) {
                std::cerr << "[Sub][Subscribe] 重试异常: " << e.what() << std::endl;
            }
        }

        if (onFailure) {
            onFailure(messageId, "subscribe failed");
        }
        svc.eraseSubCallback(messageId);
    }

    void on_success(const mqtt::token&) override {
        std::cout << "[Sub][Subscribe] 订阅成功, messageId=" << messageId << std::endl;
        if (onSuccess) {
            onSuccess(messageId);
        }
        svc.eraseSubCallback(messageId);
    }

private:
    phahoSubService& svc;
    std::string messageId;
    std::string topic;
    int qos;
    DeliverySuccessHandler onSuccess;
    DeliveryFailureHandler onFailure;
    int retryCnt;
};

class phahoSubService::phahoPusbCallback : public virtual mqtt::callback {
public:
    explicit phahoPusbCallback(phahoSubService& owner) : svc(owner) {}

    void connected(const std::string& cause) override {
        std::cout << "[Sub][Callback] connected: " << cause << std::endl;
        svc.connectedFlag.store(true);
        if (svc.onConnected) {
            svc.onConnected();
        }
    }

    void connection_lost(const std::string& cause) override {
        std::cerr << "[Sub][Callback] connection_lost: " << cause << std::endl;
        svc.connectedFlag.store(false);
        if (svc.onConnectionLost) {
            svc.onConnectionLost(cause);
        }
        svc.connect();
    }

    void message_arrived(mqtt::const_message_ptr msg) override {
        if (!msg) {
            return;
        }
        mqttAssemblePacked pack;
        pack.topic = msg->get_topic();
        pack.payload = msg->to_string();
        pack.createdAtMs = nowMs();
        if (svc.onMessageArrived) {
            svc.onMessageArrived(pack);
        }
    }

private:
    phahoSubService& svc;
};

phahoSubService::phahoSubService(const std::string& server, const std::string& userId)
    : subIService(server, userId),
      client(server, userId),
      connectedFlag(false),
      maxConnectRetry(5),
      maxSubscribeRetry(3) {
    connOpts.set_clean_session(true);
    connOpts.set_connect_timeout(kConnectTimeoutSec);
    connOpts.set_keep_alive_interval(20);
    connOpts.set_automatic_reconnect(true);

    pahoCb = std::make_shared<phahoPusbCallback>(*this);
    client.set_callback(*pahoCb);
}

phahoSubService::~phahoSubService() {
    disconnect();
}

bool phahoSubService::connect() {
    connectCb = std::make_shared<connectCallBack>(*this, 0);
    try {
        client.connect(connOpts, nullptr, *connectCb);
        return true;
    } catch (const mqtt::exception& e) {
        std::cerr << "[Sub][Connect] 异常: " << e.what() << std::endl;
        return false;
    }
}

bool phahoSubService::subscribe(const std::string& topic,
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

    auto cb = std::make_shared<subCallBack>(*this,
                                            messageId,
                                            topic,
                                            qos,
                                            onSuccess,
                                            onFailure,
                                            0);
    {
        std::lock_guard<std::mutex> lk(callbackMutex);
        subCbMap[messageId] = cb;
    }

    try {
        client.subscribe(topic, qos, nullptr, *cb);
        return true;
    } catch (const mqtt::exception& e) {
        std::cerr << "[Sub][Subscribe] 异常: " << e.what() << std::endl;
        if (onFailure) {
            onFailure(messageId, e.what());
        }
        eraseSubCallback(messageId);
        return false;
    }
}

void phahoSubService::disconnect() {
    try {
        if (connectedFlag.load()) {
            client.disconnect()->wait();
            connectedFlag.store(false);
        }
    } catch (const mqtt::exception& e) {
        std::cerr << "[Sub][Disconnect] 异常: " << e.what() << std::endl;
    }
}

bool phahoSubService::isConnected() const {
    return connectedFlag.load();
}

void phahoSubService::setOnConnected(const std::function<void()>& cb) {
    onConnected = cb;
}

void phahoSubService::setOnConnectionLost(const std::function<void(const std::string&)>& cb) {
    onConnectionLost = cb;
}

void phahoSubService::setOnMessageArrived(const std::function<void(const mqttAssemblePacked&)>& cb) {
    onMessageArrived = cb;
}

void phahoSubService::eraseSubCallback(const std::string& messageId) {
    std::lock_guard<std::mutex> lk(callbackMutex);
    subCbMap.erase(messageId);
}
