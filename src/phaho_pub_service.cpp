#include "phaho_pub_service.h"

#include <chrono>
#include <iostream>
#include <thread>

namespace {
constexpr int kConnectTimeoutSec = 10;
}

class phahoPubService::connectCallBack : public virtual mqtt::iaction_listener {
public:
    connectCallBack(phahoPubService& owner, int retry) : svc(owner), retryCnt(retry) {}

    void on_failure(const mqtt::token&) override {
        std::cerr << "[Pub][Connect] 连接失败，重试次数: " << retryCnt << std::endl;
        if (retryCnt < svc.maxConnectRetry) {
            std::this_thread::sleep_for(std::chrono::milliseconds(500));
            svc.connectCb = std::make_shared<connectCallBack>(svc, retryCnt + 1);
            try {
                svc.client.connect(svc.connOpts, nullptr, *svc.connectCb);
            } catch (const mqtt::exception& e) {
                std::cerr << "[Pub][Connect] 重连异常: " << e.what() << std::endl;
            }
        }
    }

    void on_success(const mqtt::token&) override {
        svc.connectedFlag.store(true);
        std::cout << "[Pub][Connect] 连接成功" << std::endl;
        if (svc.onConnected) {
            svc.onConnected();
        }
    }

private:
    phahoPubService& svc;
    int retryCnt;
};

class phahoPubService::pubCallBack : public virtual mqtt::iaction_listener {
public:
    pubCallBack(phahoPubService& owner,
                std::string mid,
                std::string t,
                std::string p,
                int q,
                bool r,
                DeliverySuccessHandler ok,
                DeliveryFailureHandler fail,
                int retry)
        : svc(owner),
          messageId(std::move(mid)),
          topic(std::move(t)),
          payload(std::move(p)),
          qos(q),
          retain(r),
          onSuccess(std::move(ok)),
          onFailure(std::move(fail)),
          retryCnt(retry) {}

    void on_failure(const mqtt::token&) override {
        std::cerr << "[Pub][Publish] 发布失败, messageId=" << messageId
                  << ", retry=" << retryCnt << std::endl;
        if (retryCnt < svc.maxPublishRetry) {
            auto next = std::make_shared<pubCallBack>(svc,
                                                      messageId,
                                                      topic,
                                                      payload,
                                                      qos,
                                                      retain,
                                                      onSuccess,
                                                      onFailure,
                                                      retryCnt + 1);
            {
                std::lock_guard<std::mutex> lk(svc.callbackMutex);
                svc.pubCbMap[messageId] = next;
            }
            try {
                mqtt::message_ptr msg = mqtt::make_message(topic, payload);
                msg->set_qos(qos);
                msg->set_retained(retain);
                svc.client.publish(msg, nullptr, *next);
                return;
            } catch (const mqtt::exception& e) {
                std::cerr << "[Pub][Publish] 重试异常: " << e.what() << std::endl;
            }
        }

        if (onFailure) {
            onFailure(messageId, "publish failed");
        }
        svc.erasePubCallback(messageId);
    }

    void on_success(const mqtt::token&) override {
        std::cout << "[Pub][Publish] 发布提交成功, messageId=" << messageId << std::endl;
        if (onSuccess) {
            onSuccess(messageId);
        }
        svc.erasePubCallback(messageId);
    }

private:
    phahoPubService& svc;
    std::string messageId;
    std::string topic;
    std::string payload;
    int qos;
    bool retain;
    DeliverySuccessHandler onSuccess;
    DeliveryFailureHandler onFailure;
    int retryCnt;
};

class phahoPubService::phahoPusbCallback : public virtual mqtt::callback {
public:
    explicit phahoPusbCallback(phahoPubService& owner) : svc(owner) {}

    void connected(const std::string& cause) override {
        std::cout << "[Pub][Callback] connected: " << cause << std::endl;
        svc.connectedFlag.store(true);
        if (svc.onConnected) {
            svc.onConnected();
        }
    }

    void connection_lost(const std::string& cause) override {
        std::cerr << "[Pub][Callback] connection_lost: " << cause << std::endl;
        svc.connectedFlag.store(false);
        if (svc.onConnectionLost) {
            svc.onConnectionLost(cause);
        }
        svc.connect();
    }

    void delivery_complete(mqtt::delivery_token_ptr tok) override {
        std::string mid = "-1";
        if (tok) {
            mid = std::to_string(tok->get_message_id());
        }
        if (svc.onDeliveryComplete) {
            svc.onDeliveryComplete(mid);
        }
    }

private:
    phahoPubService& svc;
};

phahoPubService::phahoPubService(const std::string& server, const std::string& userId)
    : pubIService(server, userId),
      client(server, userId),
      connectedFlag(false),
      maxConnectRetry(5),
      maxPublishRetry(3) {
    connOpts.set_clean_session(true);
    connOpts.set_connect_timeout(kConnectTimeoutSec);
    connOpts.set_keep_alive_interval(20);
    connOpts.set_automatic_reconnect(true);

    pahoCb = std::make_shared<phahoPusbCallback>(*this);
    client.set_callback(*pahoCb);
}

phahoPubService::~phahoPubService() {
    disconnect();
}

bool phahoPubService::connect() {
    connectCb = std::make_shared<connectCallBack>(*this, 0);
    try {
        client.connect(connOpts, nullptr, *connectCb);
        return true;
    } catch (const mqtt::exception& e) {
        std::cerr << "[Pub][Connect] 异常: " << e.what() << std::endl;
        return false;
    }
}

bool phahoPubService::publish(const std::string& topic,
                              const std::string& payload,
                              int qos,
                              bool retain,
                              const std::string& messageId,
                              DeliverySuccessHandler onSuccess,
                              DeliveryFailureHandler onFailure) {
    if (!connectedFlag.load()) {
        if (onFailure) {
            onFailure(messageId, "not connected");
        }
        return false;
    }

    auto cb = std::make_shared<pubCallBack>(*this,
                                            messageId,
                                            topic,
                                            payload,
                                            qos,
                                            retain,
                                            onSuccess,
                                            onFailure,
                                            0);
    {
        std::lock_guard<std::mutex> lk(callbackMutex);
        pubCbMap[messageId] = cb;
    }

    try {
        mqtt::message_ptr msg = mqtt::make_message(topic, payload);
        msg->set_qos(qos);
        msg->set_retained(retain);
        client.publish(msg, nullptr, *cb);
        return true;
    } catch (const mqtt::exception& e) {
        std::cerr << "[Pub][Publish] 异常: " << e.what() << std::endl;
        if (onFailure) {
            onFailure(messageId, e.what());
        }
        erasePubCallback(messageId);
        return false;
    }
}

void phahoPubService::disconnect() {
    try {
        if (connectedFlag.load()) {
            client.disconnect()->wait();
            connectedFlag.store(false);
        }
    } catch (const mqtt::exception& e) {
        std::cerr << "[Pub][Disconnect] 异常: " << e.what() << std::endl;
    }
}

bool phahoPubService::isConnected() const {
    return connectedFlag.load();
}

void phahoPubService::setOnConnected(const std::function<void()>& cb) {
    onConnected = cb;
}

void phahoPubService::setOnConnectionLost(const std::function<void(const std::string&)>& cb) {
    onConnectionLost = cb;
}

void phahoPubService::setOnDeliveryComplete(const std::function<void(const std::string&)>& cb) {
    onDeliveryComplete = cb;
}

void phahoPubService::erasePubCallback(const std::string& messageId) {
    std::lock_guard<std::mutex> lk(callbackMutex);
    pubCbMap.erase(messageId);
}
