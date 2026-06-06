#include "sub_service_appalication.h"

#include <chrono>
#include <functional>
#include <iostream>

subServiceAppalication::subServiceAppalication(const std::string& server,
                                               const std::string& userId,
                                               int clientCnt_,
                                               int maxReceive)
    : subIService(server, userId),
      running(0),
      clientCnt(clientCnt_),
      maxRecive(maxReceive),
      pahoService(std::make_shared<phahoSubService>(server, userId)),
      stopping(false) {
    if (clientCnt <= 0) {
        clientCnt = 1;
    }

    subMsgQueue.resize(static_cast<std::size_t>(clientCnt));
    for (int i = 0; i < clientCnt; ++i) {
        subMsgQueueMutex.push_back(std::unique_ptr<std::mutex>(new std::mutex()));
        workerCv.push_back(std::unique_ptr<std::condition_variable>(new std::condition_variable()));
    }

    pahoService->setOnConnected([this]() {
        running = 1;
        std::cout << "[SubApp] 连接建立，running=1" << std::endl;
    });

    pahoService->setOnConnectionLost([this](const std::string& cause) {
        running = 0;
        std::cerr << "[SubApp] 连接中断，running=0, cause=" << cause << std::endl;
    });

    pahoService->setOnMessageArrived([this](const mqttAssemblePacked& msg) {
        {
            std::lock_guard<std::mutex> lk(ingressMutex);
            ingressMsgQueue.push(msg);
        }
        ingressCv.notify_one();
    });
}

subServiceAppalication::~subServiceAppalication() {
    stop();
}

bool subServiceAppalication::start() {
    stopping.store(false);
    if (!connect()) {
        std::cerr << "[SubApp] connect发起失败" << std::endl;
    }

    dispatcherThread = std::thread(&subServiceAppalication::dispatcherLoop, this);
    for (int i = 0; i < clientCnt; ++i) {
        workerThread.push_back(std::thread(&subServiceAppalication::workerLoop, this, i));
    }
    return true;
}

void subServiceAppalication::stop() {
    if (stopping.exchange(true)) {
        return;
    }

    running = 0;
    ingressCv.notify_all();
    for (int i = 0; i < clientCnt; ++i) {
        workerCv[static_cast<std::size_t>(i)]->notify_all();
    }

    if (dispatcherThread.joinable()) {
        dispatcherThread.join();
    }

    for (std::size_t i = 0; i < workerThread.size(); ++i) {
        if (workerThread[i].joinable()) {
            workerThread[i].join();
        }
    }

    clearAllQueues();
    pahoService->disconnect();
}

bool subServiceAppalication::connect() {
    return pahoService->connect();
}

bool subServiceAppalication::subscribe(const std::string& topic,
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

    return pahoService->subscribe(topic,
                                  payload,
                                  qos,
                                  retain,
                                  messageId,
                                  onSuccess,
                                  onFailure);
}

void subServiceAppalication::dispatcherLoop() {
    while (!stopping.load()) {
        mqttAssemblePacked ingress;
        bool got = false;

        {
            std::unique_lock<std::mutex> lk(ingressMutex);
            ingressCv.wait_for(lk,
                               std::chrono::milliseconds(300),
                               [this]() { return stopping.load() || !ingressMsgQueue.empty(); });
            if (stopping.load()) {
                break;
            }
            if (!ingressMsgQueue.empty()) {
                ingress = ingressMsgQueue.front();
                ingressMsgQueue.pop();
                got = true;
            }
        }

        if (!got) {
            continue;
        }

        // 核心逻辑：按设备ID取模分发，确保同设备落到同一worker，保证业务连续
        const std::string bizKey = extractBizKey(ingress.payload, ingress.topic);
        std::size_t idx = static_cast<std::size_t>(std::hash<std::string>()(bizKey) % static_cast<std::size_t>(clientCnt));

        mqttPacked task;
        task.messageId = bizKey + "-" + std::to_string(ingress.createdAtMs);
        task.topic = ingress.topic;
        task.qos = QosLevel::QOS0;
        task.retain = false;
        task.bizKey = bizKey;
        task.createdAtMs = ingress.createdAtMs;
        task.payload = ingress.payload;

        {
            std::lock_guard<std::mutex> ql(*subMsgQueueMutex[idx]);
            subMsgQueue[idx].push(task);
        }
        workerCv[idx]->notify_one();
    }
}

void subServiceAppalication::workerLoop(int index) {
    const std::size_t idx = static_cast<std::size_t>(index);

    while (!stopping.load()) {
        std::vector<mqttPacked> batch;

        {
            std::unique_lock<std::mutex> lk(*subMsgQueueMutex[idx]);
            workerCv[idx]->wait_for(lk,
                                    std::chrono::milliseconds(300),
                                    [this, idx]() { return stopping.load() || !subMsgQueue[idx].empty(); });

            if (stopping.load()) {
                break;
            }

            int cnt = 0;
            while (!subMsgQueue[idx].empty() && cnt < maxRecive) {
                batch.push_back(subMsgQueue[idx].front());
                subMsgQueue[idx].pop();
                ++cnt;
            }
        }

        // 核心逻辑：多消费者批量处理
        // 实际项目中这里应调用上层业务处理函数
        for (std::size_t i = 0; i < batch.size(); ++i) {
            std::cout << "[SubApp][Worker-" << index << "] "
                      << "topic=" << batch[i].topic
                      << ", bizKey=" << batch[i].bizKey
                      << ", payload=" << batch[i].payload
                      << std::endl;
        }
    }
}

std::string subServiceAppalication::extractBizKey(const std::string& payload, const std::string& topic) const {
    // 无JSON库前提下，采用轻量约定：
    // payload中如果存在 "deviceId=xxx" 则取xxx，否则退化为topic做哈希分片键
    const std::string key = "deviceId=";
    std::size_t pos = payload.find(key);
    if (pos == std::string::npos) {
        return topic;
    }

    std::size_t begin = pos + key.size();
    std::size_t end = payload.find_first_of(";, \t\n\r", begin);
    if (end == std::string::npos) {
        end = payload.size();
    }

    if (end > begin) {
        return payload.substr(begin, end - begin);
    }
    return topic;
}

void subServiceAppalication::clearAllQueues() {
    {
        std::lock_guard<std::mutex> lk(ingressMutex);
        while (!ingressMsgQueue.empty()) {
            ingressMsgQueue.pop();
        }
    }

    for (int i = 0; i < clientCnt; ++i) {
        const std::size_t idx = static_cast<std::size_t>(i);
        std::lock_guard<std::mutex> lk(*subMsgQueueMutex[idx]);
        while (!subMsgQueue[idx].empty()) {
            subMsgQueue[idx].pop();
        }
    }
}
