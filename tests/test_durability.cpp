#include <limits>
#include <stdexcept>

#include "fixture.hpp"

using namespace ldds;
using std::chrono::milliseconds;

namespace {

using Ids = std::vector<std::int32_t>;

Qos durable(std::uint16_t depth = 16) { return Qos::reliable(depth).with_durability(Durability::TransientLocal); }

Ids sequence(std::int32_t first, std::int32_t last) {
    Ids out;
    for (std::int32_t i = first; i <= last; ++i) out.push_back(i);
    return out;
}

/// A participant with one reader that records what it receives.
struct Reader {
    Reader(TestNet& net, const std::string& name, std::uint64_t id, Qos qos)
        : node(net.make(name, id)),
          sub(node->create_subscriber<Pose>("pose", qos,
                                            [this](const Pose& p, const SampleInfo&) { ids.push_back(p.id); })) {}

    Ids ids;
    std::unique_ptr<Participant> node;
    Subscriber<Pose> sub;
};

struct Writer {
    Writer(TestNet& net, Qos qos) : node(net.make("writer", 1)), pub(node->create_publisher<Pose>("pose", qos)) {}

    void write(std::int32_t first, std::int32_t last) {
        for (std::int32_t i = first; i <= last; ++i) pub.write(pose(i));
    }

    std::unique_ptr<Participant> node;
    Publisher<Pose> pub;
};

void inject(Transport& from, std::uint64_t pid, const Body& body) { CHECK(from.send(encode(Packet{pid, body}))); }

Data sample(std::uint64_t seq) {
    return Data{1, seq, 0, true, "pose", "test/Pose", serialize(pose(static_cast<std::int32_t>(seq)))};
}

Heartbeat range(std::uint64_t first, std::uint64_t last) { return Heartbeat{1, first, last, "pose", "test/Pose"}; }

}  // namespace

TEST(late_joiner_receives_history_then_live_samples) {
    TestNet net;
    Writer w(net, Qos::reliable());
    w.write(1, 5);
    Reader r(net, "late", 2, durable());
    net.run(milliseconds{300}, {w.node.get(), r.node.get()});
    CHECK(r.ids == sequence(1, 5));
    w.write(6, 7);
    net.run(milliseconds{50}, {w.node.get(), r.node.get()});
    CHECK(r.ids == sequence(1, 7));
    CHECK_EQ(r.sub.stats().lost, 0U);
}

TEST(live_samples_wait_for_the_history) {
    TestNet net;
    Writer w(net, Qos::reliable());
    w.write(1, 3);
    Reader r(net, "late", 2, durable());
    // Withhold heartbeats, so that live samples are the first thing the reader sees.
    net.bus()->set_drop_filter([](const Bytes& datagram) {
        const auto packet = decode(datagram);
        return packet && std::holds_alternative<Heartbeat>(packet->body);
    });
    net.run(milliseconds{50}, {w.node.get(), r.node.get()});
    REQUIRE_EQ(w.pub.matched_subscribers(), 1U);
    w.write(4, 5);
    net.run(milliseconds{200}, {w.node.get(), r.node.get()});
    CHECK(r.ids.empty());
    CHECK_EQ(r.sub.stats().nacks_sent, 0U);
    net.bus()->set_drop_filter({});
    net.run(milliseconds{300}, {w.node.get(), r.node.get()});
    CHECK(r.ids == sequence(1, 5));
}

TEST(only_retained_history_is_replayed_and_the_rest_is_not_lost) {
    TestNet net;
    Writer w(net, Qos::reliable(3));
    w.write(1, 10);
    Reader r(net, "late", 2, durable());
    net.run(milliseconds{300}, {w.node.get(), r.node.get()});
    CHECK(r.ids == sequence(8, 10));
    CHECK_EQ(r.sub.stats().lost, 0U);
}

TEST(history_larger_than_one_nack_is_replayed_in_order) {
    TestNet net;
    Writer w(net, Qos::reliable(300));
    w.write(1, 300);
    Reader r(net, "late", 2, durable(300));
    net.run(milliseconds{1000}, {w.node.get(), r.node.get()});
    CHECK(r.ids == sequence(1, 300));
    CHECK_EQ(r.sub.stats().lost, 0U);
}

TEST(replay_survives_lost_repairs) {
    TestNet net;
    Writer w(net, Qos::reliable(20));
    w.write(1, 20);
    std::uint32_t n = 0;
    net.bus()->set_drop_filter([&n](const Bytes& datagram) {
        const auto packet = decode(datagram);
        return packet && std::holds_alternative<Data>(packet->body) && n++ % 2 == 0;
    });
    Reader r(net, "late", 2, durable(20));
    net.run(milliseconds{2000}, {w.node.get(), r.node.get()});
    CHECK(r.ids == sequence(1, 20));
}

TEST(replay_does_not_disturb_an_established_reader) {
    TestNet net;
    Writer w(net, Qos::reliable());
    Reader early(net, "early", 2, Qos::reliable());
    net.run(milliseconds{50}, {w.node.get(), early.node.get()});
    w.write(1, 4);
    net.run(milliseconds{50}, {w.node.get(), early.node.get()});
    Reader late(net, "late", 3, durable());
    net.run(milliseconds{300}, {w.node.get(), early.node.get(), late.node.get()});
    CHECK(early.ids == sequence(1, 4));
    CHECK(late.ids == sequence(1, 4));
}

TEST(local_reader_receives_history_before_new_samples) {
    TestNet net;
    Writer w(net, Qos::reliable(2));
    w.write(1, 3);
    Ids ids;
    auto sub = w.node->create_subscriber<Pose>("pose", durable(),
                                               [&ids](const Pose& p, const SampleInfo&) { ids.push_back(p.id); });
    w.write(4, 4);  // before the participant had a chance to spin
    CHECK(ids == sequence(2, 4));
    net.run(milliseconds{200}, {w.node.get()});
    CHECK(ids == sequence(2, 4));

    Ids idle;
    auto second = w.node->create_subscriber<Pose>("pose", durable(),
                                                  [&idle](const Pose& p, const SampleInfo&) { idle.push_back(p.id); });
    net.run(milliseconds{5}, {w.node.get()});
    CHECK(idle == sequence(3, 4));
}

TEST(returning_writer_is_resumed_without_duplicates) {
    TestNet net;
    Writer w(net, Qos::reliable());
    Reader r(net, "reader", 2, durable());
    net.run(milliseconds{50}, {w.node.get(), r.node.get()});
    w.write(1, 3);
    net.run(milliseconds{50}, {w.node.get(), r.node.get()});
    // Partition longer than the lease (3.5 s), with samples published meanwhile.
    net.bus()->set_drop_filter([](const Bytes&) { return true; });
    net.run(milliseconds{4000}, {w.node.get(), r.node.get()});
    CHECK(r.node->remote_participants().empty());
    w.write(4, 5);
    net.bus()->set_drop_filter({});
    net.run(milliseconds{1500}, {w.node.get(), r.node.get()});
    CHECK(r.ids == sequence(1, 5));
    CHECK_EQ(r.sub.stats().lost, 0U);
}

TEST(restarted_writer_with_the_same_id_is_replayed_from_its_start) {
    for (const bool graceful : {true, false}) {
        TestNet net;
        Reader r(net, "reader", 2, durable());
        auto wire = net.bus()->connect();
        const Announce hello{"writer", 100, {}};
        inject(*wire, 9, hello);
        inject(*wire, 9, range(1, 5));
        for (std::uint64_t s = 1; s <= 5; ++s) inject(*wire, 9, sample(s));
        net.run(milliseconds{20}, {r.node.get()});
        CHECK(r.ids == sequence(1, 5));
        if (graceful) inject(*wire, 9, Bye{});
        net.run(milliseconds{200}, {r.node.get()});  // otherwise the 100 ms lease expires
        CHECK(r.node->remote_participants().empty());
        r.ids.clear();
        inject(*wire, 9, range(1, 2));
        inject(*wire, 9, sample(1));
        inject(*wire, 9, sample(2));
        net.run(milliseconds{20}, {r.node.get()});
        CHECK(r.ids == sequence(1, 2));
    }
}

TEST(invalid_heartbeat_ranges_are_ignored) {
    TestNet net;
    Reader r(net, "reader", 2, durable());
    auto wire = net.bus()->connect();
    inject(*wire, 9, range(0, 5));
    inject(*wire, 9, range(1000, 1));
    inject(*wire, 9, range(std::numeric_limits<std::uint64_t>::max(), 0));
    net.run(milliseconds{50}, {r.node.get()});
    CHECK_EQ(r.sub.stats().nacks_sent, 0U);
    inject(*wire, 9, range(1, 1));
    inject(*wire, 9, sample(1));
    net.run(milliseconds{50}, {r.node.get()});
    CHECK(r.ids == sequence(1, 1));
    CHECK_EQ(r.sub.stats().lost, 0U);
}

TEST(durability_requires_reliable_qos) {
    TestNet net;
    auto node = net.make("node", 1);
    const Qos qos = Qos::best_effort().with_durability(Durability::TransientLocal);
    CHECK_THROWS(node->add_reader("pose", "test/Pose", qos, [](const Bytes&, const SampleInfo&) {}),
                 std::invalid_argument);
}
