#include "pub_service_appalication.h"

#include <chrono>
#include <iostream>
#include <thread>

PubServiceAppalication::PubServiceAppalication(const std::string& server,
                                               const std::string& userId,
                                               int maxInflight,
                                               std::size_t maxQueueSize,
                                               int retryTimeout,
                                               int maxRetry)
    : pubIService(server, userId),
      running(0),
      pahoService(std::make_shared<phahoPubService>(server, userId)),
      maxnflight(maxInflight),
      maxQueue(maxQueueSize),
      stopping(false),
      retryTimeoutMs(retryTimeout),
      maxRetryTimes(maxRetry) {
    pahoService->setOnConnected([this]() {
        running = 1;
        std::cout << "[PubApp] 连接建立，running=1" << std::endl;
    });

    pahoService->setOnConnectionLost([this](const std::string& cause) {
        running = 0;
        std::cerr << "[PubApp] 连接中断，running=0, cause=" << cause << std::endl;
    });

    // 说明：Paho的delivery_complete返回的是token message id，不一定等于业务messageId。
    // MVP中主要以on_success回调删除retry队列，delivery_complete仅做日志或兜底处理。
    pahoService->setOnDeliveryComplete([this](const std::string& messageId) {
        markDelivered(messageId);
    });
}

PubServiceAppalication::~PubServiceAppalication() {
    stop();
}

bool PubServiceAppalication::start() {
    stopping.store(false);
    if (!connect()) {
        std::cerr << "[PubApp] connect发起失败" << std::endl;
    }

    pubThread = std::thread(&PubServiceAppalication::pubLoop, this);
    retryThread = std::thread(&PubServiceAppalication::retryLoop, this);
    return true;
}

void PubServiceAppalication::stop() {
    if (stopping.exchange(true)) {
        return;
    }

    running = 0;
    pubCv.notify_all();

    if (pubThread.joinable()) {
        pubThread.join();
    }
    if (retryThread.joinable()) {
        retryThread.join();
    }

    clearAllQueues();
    pahoService->disconnect();
}

bool PubServiceAppalication::connect() {
    return pahoService->connect();
}

bool PubServiceAppalication::publish(const std::string& topic,
                                     const std::string& payload,
                                     int qos,
                                     bool retain,
                                     const std::string& messageId,
                                     DeliverySuccessHandler onSuccess,
                                     DeliveryFailureHandler onFailure) {
    if (stopping.load()) {
        if (onFailure) {
            onFailure(messageId, "service stopping");
        }
        return false;
    }

    mqttPacked msg;
    msg.messageId = messageId;
    msg.topic = topic;
    msg.qos = static_cast<QosLevel>(qos);
    msg.retain = retain;
    msg.bizKey = messageId;
    msg.createdAtMs = nowMs();
    msg.payload = payload;

    PublishTask task;
    task.msg = msg;
    task.onSuccess = std::move(onSuccess);
    task.onFailure = std::move(onFailure);
    return enqueueOne(task);
}

void PubServiceAppalication::pubLoop() {
    while (!stopping.load()) {
        std::vector<PublishTask> batch;

        {
            std::unique_lock<std::mutex> lk(pubMsgQueueMutex);
            pubCv.wait_for(lk,
                           std::chrono::milliseconds(300),
                           [this]() { return stopping.load() || !pubMsgQueue.empty(); });

            if (stopping.load()) {
                break;
            }

            int take = 0;
            while (!pubMsgQueue.empty() && take < maxnflight) {
                batch.push_back(pubMsgQueue.front());
                pubMsgQueue.pop();
                ++take;
            }
        }

        // 核心逻辑：
        // 1) 单消费者线程从待发送队列取批次
        // 2) 调用Paho异步发布
        // 3) 发送后放入retryMsgQueue，等待成功回调或超时重试线程处理
        for (std::size_t i = 0; i < batch.size(); ++i) {
            RetryNode node;
            node.msg = batch[i].msg;
            node.onSuccess = batch[i].onSuccess;
            node.onFailure = batch[i].onFailure;
            node.retryCount = 0;
            node.lastSendAtMs = nowMs();

            auto successWrap = [this, userSuccess = batch[i].onSuccess](const std::string& mid) {
                markDelivered(mid);
                if (userSuccess) {
                    userSuccess(mid);
                }
            };

            auto failureWrap = [this, id = batch[i].msg.messageId, userFailure = batch[i].onFailure](const std::string&,
                                                                                                      const std::string& reason) {
                if (userFailure) {
                    userFailure(id, reason);
                }
            };

            bool ok = pahoService->publish(batch[i].msg.topic,
                                           batch[i].msg.payload,
                                           static_cast<int>(batch[i].msg.qos),
                                           batch[i].msg.retain,
                                           batch[i].msg.messageId,
                                           successWrap,
                                           failureWrap);

            if (!ok) {
                node.retryCount = 1;
            }

            std::lock_guard<std::mutex> rl(retryMutex);
            retryMsgQueue[node.msg.messageId] = node;
        }
    }
}

void PubServiceAppalication::retryLoop() {
    while (!stopping.load()) {
        std::this_thread::sleep_for(std::chrono::milliseconds(300));
        if (stopping.load()) {
            break;
        }

        std::vector<RetryNode> timeoutNodes;
        const int64_t now = nowMs();

        {
            std::lock_guard<std::mutex> lk(retryMutex);
            for (std::unordered_map<std::string, RetryNode>::iterator it = retryMsgQueue.begin();
                 it != retryMsgQueue.end();
                 ++it) {
                if (now - it->second.lastSendAtMs >= retryTimeoutMs) {
                    timeoutNodes.push_back(it->second);
                }
            }
        }

        // 核心逻辑：超时老化
        // - 到达超时时间：重发
        // - 超过最大重试：销毁并回调失败
        for (std::size_t i = 0; i < timeoutNodes.size(); ++i) {
            RetryNode node = timeoutNodes[i];

            if (node.retryCount >= maxRetryTimes) {
                std::cerr << "[PubApp][Retry] 超过最大重试，丢弃 messageId=" << node.msg.messageId << std::endl;
                if (node.onFailure) {
                    node.onFailure(node.msg.messageId, "max retry exceeded");
                }
                std::lock_guard<std::mutex> lk(retryMutex);
                retryMsgQueue.erase(node.msg.messageId);
                continue;
            }

            node.retryCount += 1;
            node.lastSendAtMs = nowMs();

            auto successWrap = [this, userSuccess = node.onSuccess](const std::string& mid) {
                markDelivered(mid);
                if (userSuccess) {
                    userSuccess(mid);
                }
            };

            auto failureWrap = [id = node.msg.messageId, userFailure = node.onFailure](const std::string&,
                                                                                        const std::string& reason) {
                if (userFailure) {
                    userFailure(id, reason);
                }
            };

            bool ok = pahoService->publish(node.msg.topic,
                                           node.msg.payload,
                                           static_cast<int>(node.msg.qos),
                                           node.msg.retain,
                                           node.msg.messageId,
                                           successWrap,
                                           failureWrap);

            std::lock_guard<std::mutex> lk(retryMutex);
            if (ok) {
                retryMsgQueue[node.msg.messageId] = node;
            } else {
                retryMsgQueue[node.msg.messageId] = node;
            }
        }
    }
}

bool PubServiceAppalication::enqueueOne(const PublishTask& task) {
    {
        std::lock_guard<std::mutex> lk(pubMsgQueueMutex);
        if (pubMsgQueue.size() >= maxQueue) {
            if (task.onFailure) {
                task.onFailure(task.msg.messageId, "queue backpressure");
            }
            return false;
        }
        pubMsgQueue.push(task);
    }
    pubCv.notify_one();
    return true;
}

void PubServiceAppalication::markDelivered(const std::string& messageId) {
    std::lock_guard<std::mutex> lk(retryMutex);
    retryMsgQueue.erase(messageId);
}

void PubServiceAppalication::clearAllQueues() {
    {
        std::lock_guard<std::mutex> lk(pubMsgQueueMutex);
        while (!pubMsgQueue.empty()) {
            pubMsgQueue.pop();
        }
    }
    {
        std::lock_guard<std::mutex> lk(retryMutex);
        retryMsgQueue.clear();
    }
}
