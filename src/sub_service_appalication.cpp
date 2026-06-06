#include "sub_service_appalication.h"

#include <algorithm>
#include <chrono>
#include <functional>
#include <iostream>

#include "phaho_sub_service.h"
#include "tuya_sub_service.h"

subServiceAppalication::subServiceAppalication(const std::string& server,
                                               const std::string& userId,
                                               int clientCnt_,
                                               int maxReceive,
                                               const std::string& backend_,
                                               const std::string& tuyaDeviceSecret,
                                               uint16_t tuyaPort,
                                               uint32_t tuyaKeepalive,
                                               uint32_t tuyaTimeoutMs)
    : subIService(server, userId),
      running(0),
      clientCnt(clientCnt_),
      maxRecive(maxReceive),
      backend(backend_),
      stopping(false) {
    std::transform(backend.begin(), backend.end(), backend.begin(),
                   [](unsigned char c) { return static_cast<char>(std::tolower(c)); });

    if (backend == "tuya") {
        mqttService = std::make_shared<tuyaSubService>(server,
                                                       userId,
                                                       tuyaDeviceSecret,
                                                       tuyaPort,
                                                       tuyaKeepalive,
                                                       tuyaTimeoutMs);
    } else {
        backend = "paho";
        mqttService = std::make_shared<phahoSubService>(server, userId);
    }

    if (clientCnt <= 0) {
        clientCnt = 1;
    }

    subMsgQueue.resize(static_cast<std::size_t>(clientCnt));
    for (int i = 0; i < clientCnt; ++i) {
        subMsgQueueMutex.push_back(std::unique_ptr<std::mutex>(new std::mutex()));
        workerCv.push_back(std::unique_ptr<std::condition_variable>(new std::condition_variable()));
    }

    if (std::shared_ptr<phahoSubService> paho = std::dynamic_pointer_cast<phahoSubService>(mqttService)) {
        paho->setOnConnected([this]() {
            running = 1;
            std::cout << "[SubApp] 连接建立，running=1" << std::endl;
        });

        paho->setOnConnectionLost([this](const std::string& cause) {
            running = 0;
            std::cerr << "[SubApp] 连接中断，running=0, cause=" << cause << std::endl;
        });

        paho->setOnMessageArrived([this](const mqttAssemblePacked& msg) {
            {
                std::lock_guard<std::mutex> lk(ingressMutex);
                ingressMsgQueue.push(msg);
            }
            ingressCv.notify_one();
        });
    }

    if (std::shared_ptr<tuyaSubService> tuya = std::dynamic_pointer_cast<tuyaSubService>(mqttService)) {
        tuya->setOnConnected([this]() {
            running = 1;
            std::cout << "[SubApp] Tuya连接建立，running=1" << std::endl;
        });

        tuya->setOnConnectionLost([this](const std::string& cause) {
            running = 0;
            std::cerr << "[SubApp] Tuya连接中断，running=0, cause=" << cause << std::endl;
        });

        tuya->setOnMessageArrived([this](const mqttAssemblePacked& msg) {
            {
                std::lock_guard<std::mutex> lk(ingressMutex);
                ingressMsgQueue.push(msg);
            }
            ingressCv.notify_one();
        });
    }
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

    if (std::shared_ptr<phahoSubService> paho = std::dynamic_pointer_cast<phahoSubService>(mqttService)) {
        paho->disconnect();
    }
    if (std::shared_ptr<tuyaSubService> tuya = std::dynamic_pointer_cast<tuyaSubService>(mqttService)) {
        tuya->disconnect();
    }
}

bool subServiceAppalication::connect() {
    return mqttService && mqttService->connect();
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

    return mqttService->subscribe(topic,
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
