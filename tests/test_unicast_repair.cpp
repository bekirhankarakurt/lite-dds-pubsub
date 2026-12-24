#include <map>

#include "fixture.hpp"

using namespace ldds;
using std::chrono::milliseconds;

namespace {

/// What one participant's link does to incoming DATA, and what it saw.
struct Link {
    std::map<std::uint64_t, int> drops;     ///< seq -> arrivals still to lose
    std::map<std::uint64_t, int> arrivals;  ///< seq -> datagrams that reached the link, lost or not
};

class LossyPort final : public Transport {
public:
    LossyPort(std::unique_ptr<Transport> inner, std::shared_ptr<Link> link)
        : inner_(std::move(inner)), link_(std::move(link)) {}

    bool send(const Bytes& datagram) override { return inner_->send(datagram); }
    bool send_to(const Bytes& datagram, const PeerAddress& to) override { return inner_->send_to(datagram, to); }
    std::optional<PeerAddress> last_source() const override { return inner_->last_source(); }

    std::optional<Bytes> receive(milliseconds timeout) override {
        auto datagram = inner_->receive(timeout);
        while (datagram && lose(*datagram)) datagram = inner_->receive(timeout);
        return datagram;
    }

private:
    bool lose(const Bytes& datagram) {
        const auto packet = decode(datagram);
        if (!packet) return false;
        const auto* d = std::get_if<Data>(&packet->body);
        if (d == nullptr) return false;
        ++link_->arrivals[d->seq];
        int& left = link_->drops[d->seq];
        if (left == 0) return false;
        --left;
        return true;
    }

    std::unique_ptr<Transport> inner_;
    std::shared_ptr<Link> link_;
};

/// A transport that only implements the multicast part of the interface.
class MulticastOnlyPort final : public Transport {
public:
    explicit MulticastOnlyPort(std::unique_ptr<Transport> inner) : inner_(std::move(inner)) {}

    bool send(const Bytes& datagram) override { return inner_->send(datagram); }
    std::optional<Bytes> receive(milliseconds timeout) override { return inner_->receive(timeout); }

private:
    std::unique_ptr<Transport> inner_;
};

struct Node {
    Node(TestNet& net, const std::string& name, std::uint64_t id)
        : participant(net.make(name, id, std::make_unique<LossyPort>(net.bus()->connect(), link))),
          sub(participant->create_subscriber<Pose>("pose", Qos::reliable(), [this](const Pose& p, const SampleInfo&) {
              ids.push_back(p.id);
          })) {}

    std::shared_ptr<Link> link{std::make_shared<Link>()};
    std::vector<std::int32_t> ids;
    std::unique_ptr<Participant> participant;
    Subscriber<Pose> sub;
};

/// One reliable writer and two reliable readers, each behind its own lossy link.
struct Rig {
    explicit Rig(bool writer_has_unicast = true) {
        std::unique_ptr<Transport> port = net.bus()->connect();
        if (!writer_has_unicast) port = std::make_unique<MulticastOnlyPort>(std::move(port));
        writer = net.make("writer", 1, std::move(port));
        pub = writer->create_publisher<Pose>("pose", Qos::reliable());
        run(milliseconds{100});
    }

    void run(milliseconds total) { net.run(total, {writer.get(), b.participant.get(), c.participant.get()}); }

    void publish_five() {
        for (std::int32_t i = 1; i <= 5; ++i) {
            pub.write(pose(i));
            run(milliseconds{10});
        }
        run(milliseconds{200});
    }

    TestNet net;
    std::unique_ptr<Participant> writer;
    Publisher<Pose> pub;
    Node b{net, "beta", 2};
    Node c{net, "gamma", 3};
};

const std::vector<std::int32_t> kAllFive{1, 2, 3, 4, 5};

}  // namespace

TEST(each_reader_receives_only_the_repairs_it_asked_for) {
    Rig rig;
    rig.b.link->drops[2] = 1;
    rig.c.link->drops[4] = 1;
    rig.publish_five();
    CHECK(rig.b.ids == kAllFive);
    CHECK(rig.c.ids == kAllFive);
    CHECK_EQ(rig.b.link->arrivals[2], 2);
    CHECK_EQ(rig.b.link->arrivals[4], 1);
    CHECK_EQ(rig.c.link->arrivals[2], 1);
    CHECK_EQ(rig.c.link->arrivals[4], 2);
    CHECK_EQ(rig.pub.stats().retransmitted, 2U);
    CHECK_EQ(rig.pub.stats().unicast_repairs, 2U);
}

TEST(repairs_are_multicast_without_a_unicast_address) {
    Rig rig(false);
    rig.b.link->drops[2] = 1;
    rig.publish_five();
    CHECK(rig.b.ids == kAllFive);
    CHECK(rig.c.ids == kAllFive);
    CHECK_EQ(rig.c.link->arrivals[2], 2);
    CHECK_EQ(rig.c.sub.stats().duplicates, 1U);
    CHECK_EQ(rig.pub.stats().retransmitted, 1U);
    CHECK_EQ(rig.pub.stats().unicast_repairs, 0U);
}

TEST(a_repeated_request_falls_back_to_multicast) {
    Rig rig;
    rig.b.link->drops[2] = 2;  // the original and the unicast repair
    rig.publish_five();
    CHECK(rig.b.ids == kAllFive);
    CHECK_EQ(rig.b.link->arrivals[2], 3);
    CHECK_EQ(rig.c.link->arrivals[2], 2);
    CHECK_EQ(rig.pub.stats().retransmitted, 2U);
    CHECK_EQ(rig.pub.stats().unicast_repairs, 1U);
}

TEST(a_nack_from_an_unannounced_address_is_not_answered_by_unicast) {
    Rig rig;
    rig.publish_five();
    const auto intruder = rig.net.bus()->connect();
    const std::uint32_t writer_id = 1;
    REQUIRE(intruder->send(encode(Packet{2, Nack{1, writer_id, {3}}})));   // claims to be beta
    REQUIRE(intruder->send(encode(Packet{99, Nack{1, writer_id, {4}}})));  // unknown participant
    rig.run(milliseconds{20});
    CHECK_EQ(rig.pub.stats().retransmitted, 2U);
    CHECK_EQ(rig.pub.stats().unicast_repairs, 0U);
    CHECK_EQ(rig.b.link->arrivals[3], 2);
    CHECK_EQ(rig.c.link->arrivals[3], 2);
    CHECK_EQ(rig.c.link->arrivals[4], 2);
}
