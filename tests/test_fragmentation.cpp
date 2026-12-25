#include <algorithm>
#include <cstdint>
#include <stdexcept>
#include <vector>

#include "fixture.hpp"

using namespace ldds;
using std::chrono::milliseconds;

namespace {

using Blob = std::vector<std::uint8_t>;

constexpr std::size_t kFrag = 64;

Config frag_config(std::size_t fragment_size = kFrag, std::size_t max_sample_size = kDefaultMaxSampleSize) {
    Config cfg;
    cfg.fragment_size = fragment_size;
    cfg.max_sample_size = max_sample_size;
    return cfg;
}

Blob blob(std::size_t n, std::uint8_t seed = 1) {
    Blob out(n);
    for (std::size_t i = 0; i < n; ++i) out[i] = static_cast<std::uint8_t>(seed + i);
    return out;
}

DataFrag frag_packet(std::uint64_t seq, std::uint32_t index, std::uint32_t count, std::uint32_t total,
                     std::uint32_t fragment_size, Bytes payload, bool reliable = true) {
    return DataFrag{1, seq, 0, reliable, "blob", "seq<u8>", total, fragment_size, index, count, std::move(payload)};
}

void inject(Transport& from, std::uint64_t pid, const Body& body) { CHECK(from.send(encode(Packet{pid, body}))); }

struct Rig {
    explicit Rig(Qos writer_qos, Qos reader_qos, std::size_t fragment_size = kFrag)
        : a(net.make("alpha", 1, frag_config(fragment_size))), b(net.make("beta", 2, frag_config(fragment_size))) {
        pub = a->create_publisher<Blob>("blob", writer_qos);
        sub = b->create_subscriber<Blob>("blob", reader_qos, [this](const Blob& v, const SampleInfo&) {
            got.push_back(v);
        });
        b->set_event_handler([this](const Event& e) {
            if (e.kind == EventKind::SamplesLost) lost_events += e.count;
        });
        net.run(milliseconds{100}, {a.get(), b.get()});
    }

    TestNet net;
    std::unique_ptr<Participant> a;
    std::unique_ptr<Participant> b;
    Publisher<Blob> pub;
    Subscriber<Blob> sub;
    std::vector<Blob> got;
    std::uint64_t lost_events{0};
};

}  // namespace

TEST(small_samples_are_still_sent_as_data) {
    TestNet net;
    auto a = net.make("alpha", 1, frag_config());
    auto b = net.make("beta", 2, frag_config());
    auto pub = a->create_publisher<Blob>("blob", Qos::reliable());
    auto sub = b->create_subscriber<Blob>("blob", Qos::reliable());
    net.run(milliseconds{100}, {a.get(), b.get()});
    bool saw_data = false;
    bool saw_frag = false;
    net.bus()->set_drop_filter([&](const Bytes& datagram) {
        const auto packet = decode(datagram);
        if (!packet) return false;
        saw_data = saw_data || std::holds_alternative<Data>(packet->body);
        saw_frag = saw_frag || std::holds_alternative<DataFrag>(packet->body);
        return false;
    });
    pub.write(blob(16));
    net.run(milliseconds{20}, {a.get(), b.get()});
    CHECK(saw_data);
    CHECK(!saw_frag);
    CHECK_EQ(sub.take_all().size(), 1U);
}

TEST(large_sample_round_trip) {
    Rig rig(Qos::reliable(), Qos::reliable());
    const Blob sample = blob(500);
    rig.pub.write(sample);
    rig.net.run(milliseconds{50}, {rig.a.get(), rig.b.get()});
    REQUIRE_EQ(rig.got.size(), 1U);
    CHECK(rig.got[0] == sample);
    CHECK_EQ(rig.sub.stats().reassembled, 1U);
    CHECK(rig.pub.stats().fragments_sent >= 2U);
    CHECK_EQ(rig.sub.stats().lost, 0U);
}

TEST(lost_fragments_are_repaired) {
    Rig rig(Qos::reliable(), Qos::reliable());
    std::uint32_t seen = 0;
    rig.net.bus()->set_drop_filter([&seen](const Bytes& datagram) {
        const auto packet = decode(datagram);
        if (!packet) return false;
        const auto* f = std::get_if<DataFrag>(&packet->body);
        return f != nullptr && f->seq == 1 && f->fragment_index == 2 && seen++ == 0;
    });
    const Blob sample = blob(400);
    rig.pub.write(sample);
    rig.net.run(milliseconds{300}, {rig.a.get(), rig.b.get()});
    REQUIRE_EQ(rig.got.size(), 1U);
    CHECK(rig.got[0] == sample);
    CHECK(rig.sub.stats().nacks_sent >= 1U);
    CHECK(rig.pub.stats().fragments_retransmitted >= 1U);
    CHECK_EQ(rig.sub.stats().lost, 0U);
}

TEST(complete_loss_of_a_fragmented_sample_is_recovered) {
    Rig rig(Qos::reliable(), Qos::reliable());
    rig.pub.write(blob(8, 1));  // establish per-writer sequence state
    rig.net.run(milliseconds{20}, {rig.a.get(), rig.b.get()});
    REQUIRE_EQ(rig.got.size(), 1U);
    rig.net.bus()->set_drop_filter([](const Bytes& datagram) {
        const auto packet = decode(datagram);
        return packet && std::holds_alternative<DataFrag>(packet->body);
    });
    const Blob sample = blob(300);
    rig.pub.write(sample);
    rig.net.run(milliseconds{50}, {rig.a.get(), rig.b.get()});
    CHECK_EQ(rig.got.size(), 1U);
    rig.net.bus()->set_drop_filter({});
    rig.net.run(milliseconds{400}, {rig.a.get(), rig.b.get()});
    REQUIRE_EQ(rig.got.size(), 2U);
    CHECK(rig.got[1] == sample);
    CHECK_EQ(rig.sub.stats().lost, 0U);
}

TEST(reordered_fragments_are_reassembled) {
    TestNet net;
    auto reader = net.make("reader", 2, frag_config());
    Blob got;
    auto sub = reader->create_subscriber<Blob>("blob", Qos::reliable(),
                                               [&got](const Blob& v, const SampleInfo&) { got = v; });
    auto wire = net.bus()->connect();
    const Blob sample = blob(200);
    const Bytes payload = serialize(sample);
    const auto total = static_cast<std::uint32_t>(payload.size());
    const std::uint32_t fs = 64;
    const std::uint32_t count = (total + fs - 1U) / fs;
    REQUIRE(count >= 3U);
    for (std::uint32_t i = count; i-- > 0;) {
        const std::size_t offset = static_cast<std::size_t>(i) * fs;
        const std::size_t n = std::min<std::size_t>(fs, payload.size() - offset);
        Bytes slice{payload.begin() + static_cast<std::ptrdiff_t>(offset),
                    payload.begin() + static_cast<std::ptrdiff_t>(offset + n)};
        inject(*wire, 9, frag_packet(1, i, count, total, fs, std::move(slice)));
    }
    net.run(milliseconds{20}, {reader.get()});
    CHECK(got == sample);
    CHECK_EQ(sub.stats().reassembled, 1U);
}

TEST(duplicate_fragments_are_ignored) {
    TestNet net;
    auto reader = net.make("reader", 2, frag_config());
    std::vector<Blob> got;
    auto sub = reader->create_subscriber<Blob>("blob", Qos::reliable(),
                                               [&got](const Blob& v, const SampleInfo&) { got.push_back(v); });
    auto wire = net.bus()->connect();
    const Blob sample = blob(150);
    const Bytes payload = serialize(sample);
    const auto total = static_cast<std::uint32_t>(payload.size());
    const std::uint32_t fs = 64;
    const std::uint32_t count = (total + fs - 1U) / fs;
    auto send_all = [&] {
        for (std::uint32_t i = 0; i < count; ++i) {
            const std::size_t offset = static_cast<std::size_t>(i) * fs;
            const std::size_t n = std::min<std::size_t>(fs, payload.size() - offset);
            Bytes slice{payload.begin() + static_cast<std::ptrdiff_t>(offset),
                        payload.begin() + static_cast<std::ptrdiff_t>(offset + n)};
            inject(*wire, 9, frag_packet(1, i, count, total, fs, std::move(slice)));
        }
    };
    send_all();
    send_all();
    net.run(milliseconds{20}, {reader.get()});
    REQUIRE_EQ(got.size(), 1U);
    CHECK(got[0] == sample);
    CHECK(sub.stats().duplicates >= 1U);
}

TEST(best_effort_incomplete_sample_is_dropped) {
    Rig rig(Qos::best_effort(), Qos::best_effort());
    rig.net.bus()->set_drop_filter([](const Bytes& datagram) {
        const auto packet = decode(datagram);
        if (!packet) return false;
        const auto* f = std::get_if<DataFrag>(&packet->body);
        return f != nullptr && f->seq == 1 && f->fragment_index == 1;
    });
    rig.pub.write(blob(200, 1));
    rig.net.run(milliseconds{20}, {rig.a.get(), rig.b.get()});
    CHECK(rig.got.empty());
    rig.pub.write(blob(200, 9));
    rig.net.run(milliseconds{20}, {rig.a.get(), rig.b.get()});
    REQUIRE_EQ(rig.got.size(), 1U);
    CHECK(rig.got[0] == blob(200, 9));
    CHECK_EQ(rig.sub.stats().lost, 1U);
    CHECK_EQ(rig.lost_events, 1U);
    CHECK(rig.sub.stats().dropped >= 1U);
}

TEST(durable_late_joiner_receives_fragmented_history) {
    TestNet net;
    auto writer = net.make("writer", 1, frag_config());
    auto pub = writer->create_publisher<Blob>("blob", Qos::reliable());
    const Blob first = blob(220, 3);
    const Blob second = blob(180, 7);
    net.run(milliseconds{20}, {writer.get()});
    pub.write(first);
    pub.write(second);
    auto late = net.make("late", 2, frag_config());
    std::vector<Blob> got;
    auto sub = late->create_subscriber<Blob>(
        "blob", Qos::reliable().with_durability(Durability::TransientLocal),
        [&got](const Blob& v, const SampleInfo&) { got.push_back(v); });
    net.run(milliseconds{400}, {writer.get(), late.get()});
    REQUIRE_EQ(got.size(), 2U);
    CHECK(got[0] == first);
    CHECK(got[1] == second);
    CHECK_EQ(sub.stats().lost, 0U);
}

TEST(hostile_fragments_are_rejected) {
    TestNet net;
    auto reader = net.make("reader", 2, frag_config(kFrag, 1024));
    auto sub = reader->create_subscriber<Blob>("blob", Qos::reliable());
    auto wire = net.bus()->connect();

    inject(*wire, 9, frag_packet(1, 0, 2, 2000, 64, Bytes(64, 1)));  // total_size above max_sample_size
    DataFrag mismatch = frag_packet(2, 0, 3, 150, 64, Bytes(64, 1));
    inject(*wire, 9, mismatch);
    mismatch.fragment_index = 1;
    mismatch.total_size = 151;  // inconsistent with the first fragment
    mismatch.payload = Bytes(64, 2);
    inject(*wire, 9, mismatch);

    inject(*wire, 9, Heartbeat{1, 1, 2, "blob", "seq<u8>"});
    net.run(milliseconds{50}, {reader.get()});
    CHECK(!sub.take().has_value());
    CHECK_EQ(sub.stats().received, 0U);
}

TEST(loopback_delivers_a_fragmented_sample) {
    TestNet net;
    auto node = net.make("local", 1, frag_config());
    auto pub = node->create_publisher<Blob>("blob", Qos::reliable());
    auto sub = node->create_subscriber<Blob>("blob", Qos::reliable());
    net.run(milliseconds{20}, {node.get()});
    const Blob sample = blob(300);
    pub.write(sample);
    const auto got = sub.take();
    REQUIRE(got.has_value());
    CHECK(got->value == sample);
}

TEST(deadline_still_applies_to_fragmented_samples) {
    TestNet net;
    auto a = net.make("alpha", 1, frag_config());
    auto b = net.make("beta", 2, frag_config());
    int missed = 0;
    b->set_event_handler([&missed](const Event& e) {
        if (e.kind == EventKind::DeadlineMissed) ++missed;
    });
    auto pub = a->create_publisher<Blob>("blob", Qos::reliable());
    auto sub = b->create_subscriber<Blob>("blob", Qos::reliable().with_deadline(milliseconds{100}));
    net.run(milliseconds{100}, {a.get(), b.get()});
    pub.write(blob(200));
    net.run(milliseconds{80}, {a.get(), b.get()});
    CHECK_EQ(missed, 0);
    net.run(milliseconds{60}, {a.get(), b.get()});
    CHECK_EQ(missed, 1);
    CHECK_EQ(sub.stats().deadline_missed, 1U);
}

TEST(publish_above_max_sample_size_fails) {
    TestNet net;
    auto node = net.make("local", 1, frag_config(kFrag, 128));
    const std::uint32_t writer = node->add_writer("blob", "seq<u8>", Qos::reliable());
    CHECK_THROWS(node->write(writer, Bytes(129, 1)), std::length_error);
    CHECK_EQ(node->write(writer, Bytes(128, 1)), 1U);
}

TEST(invalid_fragment_config_is_rejected) {
    auto bus = MemoryBus::create();
    Config zero;
    zero.fragment_size = 0;
    CHECK_THROWS(Participant(bus->connect(), zero), std::invalid_argument);
    Config huge;
    huge.max_sample_size = 0;
    CHECK_THROWS(Participant(bus->connect(), huge), std::invalid_argument);
}

TEST(fragmented_sample_crosses_udp) {
    std::unique_ptr<Participant> a;
    std::unique_ptr<Participant> b;
    try {
        UdpConfig udp;
        udp.port = 17454;
        Config ca;
        ca.name = "alpha";
        Config cb;
        cb.name = "beta";
        a = std::make_unique<Participant>(make_udp_transport(udp), ca);
        b = std::make_unique<Participant>(make_udp_transport(udp), cb);
    } catch (const std::runtime_error& e) {
        SKIP(e.what());
    }
    auto pub = a->create_publisher<Blob>("blob", Qos::reliable());
    auto sub = b->create_subscriber<Blob>("blob", Qos::reliable());
    for (int i = 0; i < 100 && pub.matched_subscribers() == 0; ++i) {
        a->spin_once(milliseconds{10});
        b->spin_once(milliseconds{10});
    }
    REQUIRE_EQ(pub.matched_subscribers(), 1U);
    const Blob sample = blob(std::size_t{300} * 1024U, 4);
    pub.write(sample);
    std::vector<Sample<Blob>> got;
    for (int i = 0; i < 400 && got.empty(); ++i) {
        a->spin_once(milliseconds{5});
        b->spin_once(milliseconds{5});
        got = sub.take_all();
    }
    REQUIRE_EQ(got.size(), 1U);
    CHECK(got[0].value == sample);
    CHECK(sub.stats().reassembled >= 1U);
}
