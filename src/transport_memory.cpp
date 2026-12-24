#include <algorithm>
#include <condition_variable>
#include <deque>

#include "ldds/transport.hpp"

namespace ldds {

struct MemoryBus::Endpoint {
    struct Delivery {
        Bytes datagram;
        PeerAddress from;
    };

    explicit Endpoint(const PeerAddress& addr) : address(addr) {}

    void push(const Bytes& datagram, const PeerAddress& from) {
        {
            std::scoped_lock lock(mutex);
            queue.push_back(Delivery{datagram, from});
        }
        cv.notify_one();
    }

    const PeerAddress address;
    std::mutex mutex;
    std::condition_variable cv;
    std::deque<Delivery> queue;
};

class MemoryBus::Port final : public Transport {
public:
    Port(std::shared_ptr<MemoryBus> bus, std::shared_ptr<Endpoint> endpoint)
        : bus_(std::move(bus)), endpoint_(std::move(endpoint)) {}

    ~Port() override { bus_->detach(endpoint_); }

    bool send(const Bytes& datagram) override {
        bus_->deliver(datagram, endpoint_->address);
        return true;
    }

    bool send_to(const Bytes& datagram, const PeerAddress& to) override {
        return bus_->deliver_to(datagram, endpoint_->address, to);
    }

    std::optional<PeerAddress> last_source() const override { return last_source_; }

    std::optional<Bytes> receive(std::chrono::milliseconds timeout) override {
        std::unique_lock<std::mutex> lock(endpoint_->mutex);
        if (endpoint_->queue.empty() && timeout.count() > 0) {
            endpoint_->cv.wait_for(lock, timeout, [this] { return !endpoint_->queue.empty(); });
        }
        if (endpoint_->queue.empty()) return std::nullopt;
        Bytes datagram = std::move(endpoint_->queue.front().datagram);
        last_source_ = endpoint_->queue.front().from;
        endpoint_->queue.pop_front();
        return datagram;
    }

private:
    std::shared_ptr<MemoryBus> bus_;
    std::shared_ptr<Endpoint> endpoint_;
    std::optional<PeerAddress> last_source_;
};

std::shared_ptr<MemoryBus> MemoryBus::create() { return std::shared_ptr<MemoryBus>(new MemoryBus()); }

std::unique_ptr<Transport> MemoryBus::connect() {
    std::shared_ptr<Endpoint> endpoint;
    {
        std::scoped_lock lock(mutex_);
        endpoint = std::make_shared<Endpoint>(PeerAddress{next_host_++, 1});
        endpoints_.push_back(endpoint);
    }
    return std::make_unique<Port>(shared_from_this(), std::move(endpoint));
}

void MemoryBus::set_drop_filter(DropFilter filter) {
    std::scoped_lock lock(mutex_);
    filter_ = std::move(filter);
}

std::uint64_t MemoryBus::datagrams_sent() const {
    std::scoped_lock lock(mutex_);
    return sent_;
}

std::uint64_t MemoryBus::datagrams_dropped() const {
    std::scoped_lock lock(mutex_);
    return dropped_;
}

bool MemoryBus::dropped(const Bytes& datagram) {
    ++sent_;
    if (!filter_ || !filter_(datagram)) return false;
    ++dropped_;
    return true;
}

void MemoryBus::deliver(const Bytes& datagram, const PeerAddress& from) {
    std::scoped_lock lock(mutex_);
    if (dropped(datagram)) return;
    for (const auto& endpoint : endpoints_) endpoint->push(datagram, from);
}

bool MemoryBus::deliver_to(const Bytes& datagram, const PeerAddress& from, const PeerAddress& to) {
    std::scoped_lock lock(mutex_);
    const auto it = std::find_if(endpoints_.begin(), endpoints_.end(),
                                 [&to](const auto& endpoint) { return endpoint->address == to; });
    if (it == endpoints_.end()) return false;
    if (!dropped(datagram)) (*it)->push(datagram, from);
    return true;
}

void MemoryBus::detach(const std::shared_ptr<Endpoint>& endpoint) {
    std::scoped_lock lock(mutex_);
    for (auto it = endpoints_.begin(); it != endpoints_.end(); ++it) {
        if (*it == endpoint) {
            endpoints_.erase(it);
            return;
        }
    }
}

}  // namespace ldds
