#include "sub_service_appalication.h"

#include <algorithm>
#include <chrono>
#include <cctype>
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
    : 
      running(0),
      clientCnt(clientCnt_),
      maxRecive(maxReceive),
      backend(backend_),
      clientState(ClientState::INIT),
      reconnectIntervalMs(1000),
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
            enqueueCtrlEvent(CtrlEvent{CtrlEventType::CONNECTED, "paho connected", {}});
        });

        paho->setOnConnectionLost([this](const std::string& cause) {
            enqueueCtrlEvent(CtrlEvent{CtrlEventType::CONNECTION_LOST, cause, {}});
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
            enqueueCtrlEvent(CtrlEvent{CtrlEventType::CONNECTED, "tuya connected", {}});
        });

        tuya->setOnConnectionLost([this](const std::string& cause) {
            enqueueCtrlEvent(CtrlEvent{CtrlEventType::CONNECTION_LOST, cause, {}});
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

    if (!ctrlThread.joinable()) {
        ctrlThread = std::thread(&subServiceAppalication::ctrlLoop, this);
    }

    dispatcherThread = std::thread(&subServiceAppalication::dispatcherLoop, this);
    for (int i = 0; i < clientCnt; ++i) {
        workerThread.push_back(std::thread(&subServiceAppalication::workerLoop, this, i));
    }

    enqueueCtrlEvent(CtrlEvent{CtrlEventType::CONNECT, "start", {}});
    return true;
}

void subServiceAppalication::stop() {
    if (stopping.exchange(true)) {
        return;
    }

    enqueueCtrlEvent(CtrlEvent{CtrlEventType::DISCONNECT, "stop", {}});
    enqueueCtrlEvent(CtrlEvent{CtrlEventType::STOP, "stop", {}});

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
    workerThread.clear();

    if (ctrlThread.joinable()) {
        ctrlThread.join();
    }

    clearAllQueues();
}

bool subServiceAppalication::connect() {
    if (stopping.load()) {
        return false;
    }
    enqueueCtrlEvent(CtrlEvent{CtrlEventType::CONNECT, "api connect", {}});
    return true;
}

bool subServiceAppalication::isConnected() const {
    // if (std::shared_ptr<phahoSubService> paho = std::dynamic_pointer_cast<phahoSubService>(mqttService)) {
    //     return paho->isConnected();
    // }
    // if (std::shared_ptr<tuyaSubService> tuya = std::dynamic_pointer_cast<tuyaSubService>(mqttService)) {
    //     return tuya->isConnected();
    // }
    return clientState.load() == ClientState::CONNECTED;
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

    if (!isConnected()) {
        if (onFailure) {
            onFailure(messageId, "client not connected");
        }
        return false;
    }

    {
        std::lock_guard<std::mutex> lk(topicStateMutex);
        auto it = topicStateMap.find(topic);
        if (it != topicStateMap.end() &&
            (it->second == TopicState::PENDING || it->second == TopicState::SUBSCRIBED)) {
            if (onFailure) {
                onFailure(messageId, "topic already subscribed or pending");
            }
            return false;
        }
        topicStateMap[topic] = TopicState::PENDING;
    }

    SubscribeTask task;
    task.topic = topic;
    task.payload = payload;
    task.qos = qos;
    task.retain = retain;
    task.messageId = messageId;
    task.onSuccess = std::move(onSuccess);
    task.onFailure = std::move(onFailure);

    enqueueCtrlEvent(CtrlEvent{CtrlEventType::SUBSCRIBE, "", task});
    return true;
}

bool subServiceAppalication::unsubscribe(const std::string& topic,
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

    if (!isConnected()) {
        if (onFailure) {
            onFailure(messageId, "client not connected");
        }
        return false;
    }

    {
        std::lock_guard<std::mutex> lk(topicStateMutex);
        auto it = topicStateMap.find(topic);
        if (it == topicStateMap.end() || it->second != TopicState::SUBSCRIBED) {
            if (onFailure) {
                onFailure(messageId, "topic not subscribed");
            }
            return false;
        }
        topicStateMap[topic] = TopicState::PENDING;
    }

    SubscribeTask task;
    task.topic = topic;
    task.payload = payload;
    task.qos = qos;
    task.retain = retain;
    task.messageId = messageId;
    task.onSuccess = std::move(onSuccess);
    task.onFailure = std::move(onFailure);

    enqueueCtrlEvent(CtrlEvent{CtrlEventType::UNSUBSCRIBE, "", task});
    return true;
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

void subServiceAppalication::ctrlLoop() {
    while (true) {
        CtrlEvent event;
        {
            std::unique_lock<std::mutex> lk(ctrlMutex);
            ctrlCv.wait(lk, [this]() { return !ctrlEventQueue.empty(); });
            event = ctrlEventQueue.front();
            ctrlEventQueue.pop();
        }

        if (event.type == CtrlEventType::STOP) {
            break;
        }

        if (event.type == CtrlEventType::CONNECT) {
            ClientState state = clientState.load();
            if (state == ClientState::WAITING_CONNECT || state == ClientState::CONNECTED) {
                continue;
            }

            clientState.store(ClientState::WAITING_CONNECT);
            bool ok = mqttService && mqttService->connect();
            if (backend == "tuya") {
                if (ok) {
                    clientState.store(ClientState::CONNECTED);
                    running = 1;
                } else {
                    enqueueCtrlEvent(CtrlEvent{CtrlEventType::CONNECT_FAILED, "tuya connect failed", {}});
                }
            } else if (!ok) {
                enqueueCtrlEvent(CtrlEvent{CtrlEventType::CONNECT_FAILED, "paho connect request failed", {}});
            }
            continue;
        }

        if (event.type == CtrlEventType::CONNECTED) {
            clientState.store(ClientState::CONNECTED);
            running = 1;
            std::cout << "[SubApp][CTRL] connected" << std::endl;
            continue;
        }

        if (event.type == CtrlEventType::CONNECT_FAILED || event.type == CtrlEventType::CONNECTION_LOST) {
            running = 0;
            clientState.store(ClientState::DISCONNECTED);
            std::cerr << "[SubApp][CTRL] disconnected/fail: " << event.reason << std::endl;
            if (!stopping.load()) {
                std::this_thread::sleep_for(std::chrono::milliseconds(reconnectIntervalMs));
                enqueueCtrlEvent(CtrlEvent{CtrlEventType::CONNECT, "reconnect", {}});
            }
            continue;
        }

        if (event.type == CtrlEventType::DISCONNECT) {
            clientState.store(ClientState::DISCONNECTING);
            running = 0;
            if (std::shared_ptr<phahoSubService> paho = std::dynamic_pointer_cast<phahoSubService>(mqttService)) {
                paho->disconnect();
            }
            if (std::shared_ptr<tuyaSubService> tuya = std::dynamic_pointer_cast<tuyaSubService>(mqttService)) {
                tuya->disconnect();
            }
            clientState.store(ClientState::DISCONNECTED);
            continue;
        }

        if (event.type == CtrlEventType::SUBSCRIBE) {
            SubscribeTask task = event.task;
            auto successWrap = [this, topic = task.topic, userSuccess = task.onSuccess](const std::string& mid) {
                {
                    std::lock_guard<std::mutex> lk(topicStateMutex);
                    topicStateMap[topic] = TopicState::SUBSCRIBED;
                }
                if (userSuccess) {
                    userSuccess(mid);
                }
            };

            auto failureWrap = [this, topic = task.topic, userFailure = task.onFailure](const std::string& mid,
                                                                                         const std::string& reason) {
                {
                    std::lock_guard<std::mutex> lk(topicStateMutex);
                    topicStateMap[topic] = TopicState::FAILED;
                }
                if (userFailure) {
                    userFailure(mid, reason);
                }
            };

            bool ok = mqttService->subscribe(task.topic,
                                             task.payload,
                                             task.qos,
                                             task.retain,
                                             task.messageId,
                                             successWrap,
                                             failureWrap);
            if (!ok) {
                std::lock_guard<std::mutex> lk(topicStateMutex);
                topicStateMap[task.topic] = TopicState::FAILED;
            }
            continue;
        }

        if (event.type == CtrlEventType::UNSUBSCRIBE) {
            SubscribeTask task = event.task;
            auto successWrap = [this, topic = task.topic, userSuccess = task.onSuccess](const std::string& mid) {
                {
                    std::lock_guard<std::mutex> lk(topicStateMutex);
                    topicStateMap[topic] = TopicState::NONE;
                }
                if (userSuccess) {
                    userSuccess(mid);
                }
            };

            auto failureWrap = [this, topic = task.topic, userFailure = task.onFailure](const std::string& mid,
                                                                                         const std::string& reason) {
                {
                    std::lock_guard<std::mutex> lk(topicStateMutex);
                    topicStateMap[topic] = TopicState::SUBSCRIBED;
                }
                if (userFailure) {
                    userFailure(mid, reason);
                }
            };

            bool ok = mqttService->unsubscribe(task.topic,
                                               task.payload,
                                               task.qos,
                                               task.retain,
                                               task.messageId,
                                               successWrap,
                                               failureWrap);
            if (!ok) {
                std::lock_guard<std::mutex> lk(topicStateMutex);
                topicStateMap[task.topic] = TopicState::SUBSCRIBED;
            }
            continue;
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

void subServiceAppalication::enqueueCtrlEvent(const CtrlEvent& event) {
    {
        std::lock_guard<std::mutex> lk(ctrlMutex);
        ctrlEventQueue.push(event);
    }
    ctrlCv.notify_one();
}
