#include "ldds/participant.hpp"

#include <algorithm>
#include <atomic>
#include <deque>
#include <iterator>
#include <limits>
#include <map>
#include <mutex>
#include <random>
#include <set>
#include <stdexcept>
#include <thread>
#include <utility>

namespace ldds {
namespace {

using Payload = std::shared_ptr<const Bytes>;
using Deferred = std::vector<std::function<void()>>;
using WriterKey = std::pair<std::uint64_t, std::uint32_t>;  // remote participant, writer id

constexpr std::size_t kMaxPending = 4096;
constexpr std::size_t kMaxNackSeqs = 64;
constexpr std::size_t kMaxFragNacks = 256;
constexpr std::size_t kMaxBatch = 256;
constexpr std::size_t kMaxResume = 256;
constexpr std::size_t kMaxNameLength = 255;
constexpr std::size_t kMaxIncompletePerWriter = 64;
constexpr std::size_t kMaxReassemblyBytes = std::size_t{16} * 1024U * 1024U;

struct StoredSample {
    std::uint64_t seq{0};
    std::int64_t timestamp_ns{0};
    Payload payload;
    std::vector<std::uint64_t> unicast_to;  ///< participants already sent a unicast repair
    std::set<std::pair<std::uint64_t, std::uint32_t>> unicast_fragments;  ///< participant, fragment index
};

struct Pending {
    std::int64_t timestamp_ns{0};
    Payload payload;
};

/// Fragments of one sample that have not yet formed a complete payload.
struct Incomplete {
    std::int64_t timestamp_ns{0};
    std::uint32_t total_size{0};
    std::uint32_t fragment_size{0};
    std::uint32_t fragment_count{0};
    bool reliable{false};
    Bytes buffer;
    std::vector<std::uint8_t> got;
    std::uint32_t received{0};
    TimePoint last_rx;
};

struct LocalWriter {
    std::uint32_t id{0};
    std::string topic;
    std::string type;
    Qos qos;
    std::uint64_t next_seq{1};
    std::deque<StoredSample> history;
    TimePoint next_heartbeat;
    WriterStats stats;
};

/// Per (reader, remote writer) reception state.
struct RemoteWriterState {
    std::uint64_t next_seq{0};
    std::uint64_t known_last{0};
    std::map<std::uint64_t, Pending> pending;
    std::map<std::uint64_t, Incomplete> incomplete;
    TimePoint last_rx;
    TimePoint next_nack;
    bool deadline_flagged{false};
    bool awaiting_range{false};  ///< durable reader that does not know yet where the writer history starts
};

struct LocalReader {
    std::uint32_t id{0};
    std::string topic;
    std::string type;
    Qos qos;
    std::shared_ptr<const Participant::RawHandler> handler;
    std::map<WriterKey, RemoteWriterState> remotes;
    /// Durable readers: next sequence number per writer whose lease expired, so that a peer that
    /// comes back does not replay samples that were already delivered.
    std::map<WriterKey, std::uint64_t> resume;
    bool replay_local{false};  ///< history of local writers still has to be delivered
    ReaderStats stats;
};

struct RemoteEntry {
    RemoteParticipant info;
    TimePoint last_seen;
    std::optional<PeerAddress> address;  ///< source of the last ANNOUNCE
};

bool compatible(const Qos& writer, const Qos& reader) {
    return reader.reliability != Reliability::Reliable || writer.reliability != Reliability::BestEffort;
}

bool is_durable(const Qos& qos) { return qos.durability == Durability::TransientLocal; }

std::uint64_t random_id() {
    std::random_device rd;
    const std::uint64_t id = (static_cast<std::uint64_t>(rd()) << 32) | rd();
    return id != 0 ? id : 1;
}

void validate_endpoint(const std::string& topic, const std::string& type_name, const Qos& qos) {
    if (topic.empty() || topic.size() > kMaxNameLength) throw std::invalid_argument("topic must be 1-255 characters");
    if (type_name.empty() || type_name.size() > kMaxNameLength) {
        throw std::invalid_argument("type name must be 1-255 characters");
    }
    if (qos.history_depth == 0) throw std::invalid_argument("history depth must be at least 1");
    if (qos.deadline.count() < 0) throw std::invalid_argument("deadline must not be negative");
    if (is_durable(qos) && qos.reliability != Reliability::Reliable) {
        throw std::invalid_argument("transient-local durability requires reliable QoS");
    }
}

}  // namespace

const char* to_string(EventKind kind) noexcept {
    switch (kind) {
        case EventKind::ParticipantDiscovered: return "participant-discovered";
        case EventKind::ParticipantLost: return "participant-lost";
        case EventKind::DeadlineMissed: return "deadline-missed";
        case EventKind::SamplesLost: return "samples-lost";
    }
    return "unknown";
}

struct Participant::Impl {
    Impl(std::unique_ptr<Transport> t, Config c)
        : transport(std::move(t)),
          config(std::move(c)),
          clock(config.clock ? config.clock : std::make_shared<SteadyClock>()),
          id(config.id != 0 ? config.id : random_id()) {
        if (!transport) throw std::invalid_argument("transport must not be null");
        if (config.fragment_size == 0 || config.fragment_size > kMaxPayload) {
            throw std::invalid_argument("fragment size must be between 1 and kMaxPayload");
        }
        if (config.max_sample_size == 0 ||
            config.max_sample_size > static_cast<std::size_t>(std::numeric_limits<std::uint32_t>::max())) {
            throw std::invalid_argument("max sample size is out of range");
        }
    }

    std::unique_ptr<Transport> transport;
    const Config config;
    const std::shared_ptr<Clock> clock;
    const std::uint64_t id;

    mutable std::mutex mutex;
    std::map<std::uint32_t, LocalWriter> writers;
    std::map<std::uint32_t, LocalReader> readers;
    std::map<std::uint64_t, RemoteEntry> remotes;
    std::shared_ptr<const EventHandler> event_handler;
    std::uint32_t next_endpoint_id{1};
    TimePoint next_announce;
    ParticipantStats stats;
    std::size_t reassembly_bytes{0};

    std::thread thread;
    std::atomic<bool> running{false};

    // ---- helpers (mutex held) -------------------------------------------------

    std::int64_t timestamp_ns(TimePoint now) const {
        return std::chrono::duration_cast<std::chrono::nanoseconds>(now.time_since_epoch()).count();
    }

    void send_packet(const Packet& packet) {
        if (transport->send(encode(packet))) {
            ++stats.packets_out;
        } else {
            ++stats.send_failures;
        }
    }

    void send_announce(TimePoint now) {
        Announce a;
        a.name = config.name;
        a.lease_ms = static_cast<std::uint32_t>(config.lease.count());
        for (const auto& entry : writers) {
            const LocalWriter& w = entry.second;
            EndpointInfo info{EndpointKind::Writer, w.id, w.topic, w.type, w.qos};
            a.endpoints.push_back(std::move(info));
        }
        for (const auto& entry : readers) {
            const LocalReader& r = entry.second;
            EndpointInfo info{EndpointKind::Reader, r.id, r.topic, r.type, r.qos};
            a.endpoints.push_back(std::move(info));
        }
        send_packet(Packet{id, std::move(a)});
        next_announce = now + config.announce_period;
    }

    void emit(Event event, Deferred& out) {
        if (!event_handler) return;
        out.emplace_back([h = event_handler, e = std::move(event)] { (*h)(e); });
    }

    std::string remote_name(std::uint64_t pid) const {
        const auto it = remotes.find(pid);
        return it == remotes.end() ? std::string{} : it->second.info.name;
    }

    static void deliver(LocalReader& r, const SampleInfo& info, const Payload& payload, Deferred& out) {
        ++r.stats.received;
        out.emplace_back([h = r.handler, payload, info] { (*h)(*payload, info); });
    }

    void note_lost(LocalReader& r, std::uint64_t pid, std::uint64_t count, Deferred& out) {
        if (count == 0) return;
        r.stats.lost += count;
        emit(Event{EventKind::SamplesLost, pid, remote_name(pid), r.topic, count}, out);
    }

    static bool has_reader(const RemoteEntry& remote, const LocalWriter& w) {
        const auto& endpoints = remote.info.endpoints;
        return std::any_of(endpoints.begin(), endpoints.end(), [&w](const EndpointInfo& e) {
            return e.kind == EndpointKind::Reader && e.topic == w.topic && e.type_name == w.type &&
                   compatible(w.qos, e.qos);
        });
    }

    bool has_remote_reader(const LocalWriter& w) const {
        return std::any_of(remotes.begin(), remotes.end(),
                           [&w](const auto& entry) { return has_reader(entry.second, w); });
    }

    /// Unicast address for repairs requested by `pid`. Empty unless the request came from the address
    /// that announced a matching reader, so a forged NACK cannot redirect repairs to another host.
    std::optional<PeerAddress> repair_address(std::uint64_t pid, const LocalWriter& w) const {
        const auto it = remotes.find(pid);
        if (it == remotes.end() || !has_reader(it->second, w)) return std::nullopt;
        const std::optional<PeerAddress> source = transport->last_source();
        return source == it->second.address ? source : std::nullopt;
    }

    [[nodiscard]] std::uint32_t fragments_for(std::size_t total) const {
        const std::size_t fs = config.fragment_size;
        return static_cast<std::uint32_t>((total + fs - 1U) / fs);
    }

    [[nodiscard]] Bytes fragment_bytes(const Bytes& payload, std::uint32_t index) const {
        const std::size_t fs = config.fragment_size;
        const std::size_t offset = static_cast<std::size_t>(index) * fs;
        const std::size_t n = std::min(fs, payload.size() - offset);
        return {payload.begin() + static_cast<std::ptrdiff_t>(offset),
                payload.begin() + static_cast<std::ptrdiff_t>(offset + n)};
    }

    DataFrag make_frag(const LocalWriter& w, std::uint64_t seq, std::int64_t ts, const Bytes& payload,
                       std::uint32_t index) const {
        const auto count = fragments_for(payload.size());
        return DataFrag{w.id,
                        seq,
                        ts,
                        w.qos.reliability == Reliability::Reliable,
                        w.topic,
                        w.type,
                        static_cast<std::uint32_t>(payload.size()),
                        static_cast<std::uint32_t>(config.fragment_size),
                        index,
                        count,
                        fragment_bytes(payload, index)};
    }

    void send_sample(LocalWriter& w, std::uint64_t seq, std::int64_t ts, const Bytes& payload) {
        const bool reliable = w.qos.reliability == Reliability::Reliable;
        if (payload.size() <= config.fragment_size) {
            send_packet(Packet{id, Data{w.id, seq, ts, reliable, w.topic, w.type, payload}});
            return;
        }
        const std::uint32_t count = fragments_for(payload.size());
        for (std::uint32_t i = 0; i < count; ++i) {
            send_packet(Packet{id, make_frag(w, seq, ts, payload, i)});
            ++w.stats.fragments_sent;
        }
    }

    /// Sends one repair datagram, preferring unicast on the first request from this participant.
    bool send_repair(LocalWriter& w, const Packet& packet, const std::optional<PeerAddress>& address,
                     bool first) {
        if (address && first && transport->send_to(encode(packet), *address)) {
            ++stats.packets_out;
            ++w.stats.unicast_repairs;
            return true;
        }
        send_packet(packet);
        return false;
    }

    void repair_sample(LocalWriter& w, StoredSample& s, std::uint64_t pid,
                       const std::optional<PeerAddress>& address) {
        ++w.stats.retransmitted;
        const bool first = std::find(s.unicast_to.begin(), s.unicast_to.end(), pid) == s.unicast_to.end();
        bool unicast = false;
        if (s.payload->size() <= config.fragment_size) {
            unicast = send_repair(w, Packet{id, Data{w.id, s.seq, s.timestamp_ns, true, w.topic, w.type, *s.payload}},
                                  address, first);
        } else {
            const std::uint32_t count = fragments_for(s.payload->size());
            for (std::uint32_t i = 0; i < count; ++i) {
                unicast = send_repair(w, Packet{id, make_frag(w, s.seq, s.timestamp_ns, *s.payload, i)}, address,
                                      first) ||
                          unicast;
                ++w.stats.fragments_retransmitted;
            }
        }
        if (unicast) s.unicast_to.push_back(pid);
    }

    void repair_fragments(LocalWriter& w, StoredSample& s, std::uint64_t pid, const std::vector<std::uint32_t>& missing,
                          const std::optional<PeerAddress>& address) {
        if (s.payload->size() <= config.fragment_size) {
            repair_sample(w, s, pid, address);
            return;
        }
        ++w.stats.retransmitted;
        const std::uint32_t count = fragments_for(s.payload->size());
        for (const std::uint32_t index : missing) {
            if (index >= count) continue;
            // Unicast until the same fragment is asked for twice; later rounds cover other fragments.
            const bool first = s.unicast_fragments.emplace(pid, index).second;
            send_repair(w, Packet{id, make_frag(w, s.seq, s.timestamp_ns, *s.payload, index)}, address, first);
            ++w.stats.fragments_retransmitted;
        }
    }

    void release_incomplete(Incomplete& inc) {
        reassembly_bytes -= inc.total_size;
        inc.buffer.clear();
        inc.got.clear();
    }

    void drop_incomplete(LocalReader& r, RemoteWriterState& st, std::uint64_t seq) {
        const auto it = st.incomplete.find(seq);
        if (it == st.incomplete.end()) return;
        release_incomplete(it->second);
        st.incomplete.erase(it);
        ++r.stats.dropped;
    }

    void drop_incomplete_before(LocalReader& r, RemoteWriterState& st, std::uint64_t seq) {
        for (auto it = st.incomplete.begin(); it != st.incomplete.end() && it->first < seq;) {
            release_incomplete(it->second);
            it = st.incomplete.erase(it);
            ++r.stats.dropped;
        }
    }

    void drop_all_incomplete(LocalReader& r, RemoteWriterState& st) {
        for (auto& entry : st.incomplete) {
            release_incomplete(entry.second);
            ++r.stats.dropped;
        }
        st.incomplete.clear();
    }

    static bool already_have(const RemoteWriterState& st, const Qos& qos, std::uint64_t seq) {
        if (st.pending.count(seq) != 0) return true;
        if (qos.reliability == Reliability::BestEffort) return seq < st.next_seq;
        return !st.awaiting_range && seq < st.next_seq;
    }

    /// Stores one fragment. Returns the assembled payload when the sample is complete.
    std::optional<Bytes> accept_fragment(LocalReader& r, RemoteWriterState& st, const DataFrag& f, TimePoint now) {
        auto it = st.incomplete.find(f.seq);
        if (it == st.incomplete.end()) {
            if (st.incomplete.size() >= kMaxIncompletePerWriter) return std::nullopt;
            // The budget always holds at least one sample of the configured maximum size.
            const std::size_t budget = std::max(kMaxReassemblyBytes, config.max_sample_size);
            if (f.total_size > budget - std::min(budget, reassembly_bytes)) {
                return std::nullopt;
            }
            Incomplete inc;
            inc.timestamp_ns = f.timestamp_ns;
            inc.total_size = f.total_size;
            inc.fragment_size = f.fragment_size;
            inc.fragment_count = f.fragment_count;
            inc.reliable = f.reliable;
            inc.buffer.assign(f.total_size, 0);
            inc.got.assign(f.fragment_count, 0);
            inc.last_rx = now;
            reassembly_bytes += f.total_size;
            it = st.incomplete.emplace(f.seq, std::move(inc)).first;
        } else {
            const Incomplete& existing = it->second;
            if (existing.total_size != f.total_size || existing.fragment_size != f.fragment_size ||
                existing.fragment_count != f.fragment_count || existing.timestamp_ns != f.timestamp_ns ||
                existing.reliable != f.reliable) {
                return std::nullopt;
            }
        }
        Incomplete& inc = it->second;
        inc.last_rx = now;
        if (f.fragment_index >= inc.fragment_count) return std::nullopt;
        const std::size_t offset = static_cast<std::size_t>(f.fragment_index) * static_cast<std::size_t>(f.fragment_size);
        if (offset > inc.buffer.size() || f.payload.size() > inc.buffer.size() - offset) return std::nullopt;
        if (inc.got[f.fragment_index] != 0) {
            ++r.stats.duplicates;
            return std::nullopt;
        }
        std::copy(f.payload.begin(), f.payload.end(), inc.buffer.begin() + static_cast<std::ptrdiff_t>(offset));
        inc.got[f.fragment_index] = 1;
        ++inc.received;
        if (inc.received < inc.fragment_count) return std::nullopt;
        Bytes assembled = std::move(inc.buffer);
        release_incomplete(inc);
        st.incomplete.erase(it);
        ++r.stats.reassembled;
        return assembled;
    }

    // ---- reception ------------------------------------------------------------

    static void drain_pending(LocalReader& r, const WriterKey& key, RemoteWriterState& st, Deferred& out) {
        while (!st.pending.empty() && st.pending.begin()->first == st.next_seq) {
            auto node = st.pending.extract(st.pending.begin());
            deliver(r, SampleInfo{key.first, key.second, node.key(), node.mapped().timestamp_ns},
                    node.mapped().payload, out);
            ++st.next_seq;
        }
    }

    /// Gives up on samples below `first`, which the writer no longer holds. Samples already received
    /// are still delivered; only the gaps between them are reported as lost.
    void skip_to(LocalReader& r, const WriterKey& key, RemoteWriterState& st, std::uint64_t first, Deferred& out) {
        drop_incomplete_before(r, st, first);
        drain_pending(r, key, st, out);
        while (st.next_seq < first) {
            const std::uint64_t next = st.pending.empty() ? first : std::min(first, st.pending.begin()->first);
            note_lost(r, key.first, next - st.next_seq, out);
            st.next_seq = next;
            drain_pending(r, key, st, out);
        }
    }

    void send_frag_nack(LocalReader& r, const WriterKey& key, std::uint64_t seq, const Incomplete& inc) {
        FragNack nack{key.first, key.second, seq, {}};
        for (std::uint32_t i = 0; i < inc.fragment_count && nack.fragments.size() < kMaxFragNacks; ++i) {
            if (inc.got[i] == 0) nack.fragments.push_back(i);
        }
        if (nack.fragments.empty()) return;
        send_packet(Packet{id, std::move(nack)});
        ++r.stats.nacks_sent;
    }

    void maybe_nack(LocalReader& r, const WriterKey& key, RemoteWriterState& st, TimePoint now) {
        if (st.awaiting_range || st.known_last < st.next_seq || now < st.next_nack) return;
        Nack nack{key.first, key.second, {}};
        bool sent_frag = false;
        // Bounded by the NACK size: known_last comes from the network and may be arbitrarily large.
        for (std::uint64_t s = st.next_seq; s <= st.known_last && nack.seqs.size() < kMaxNackSeqs; ++s) {
            if (st.pending.find(s) != st.pending.end()) continue;
            const auto inc = st.incomplete.find(s);
            if (inc != st.incomplete.end()) {
                // Fragments of this sample may still be in flight.
                if (now < inc->second.last_rx + config.nack_interval) continue;
                send_frag_nack(r, key, s, inc->second);
                sent_frag = true;
                continue;
            }
            nack.seqs.push_back(s);
        }
        const bool sent_nack = !nack.seqs.empty();
        if (sent_nack) {
            send_packet(Packet{id, std::move(nack)});
            ++r.stats.nacks_sent;
        }
        if (sent_nack || sent_frag) st.next_nack = now + config.nack_interval;
    }

    /// First heartbeat seen by a durable reader: start at the oldest sample the writer holds, or where
    /// the reader stopped if this writer was known before its lease expired.
    void begin_replay(LocalReader& r, const WriterKey& key, RemoteWriterState& st, const Heartbeat& h) {
        st.awaiting_range = false;
        st.next_seq = st.pending.empty() ? h.first_seq : std::min(h.first_seq, st.pending.begin()->first);
        const auto it = r.resume.find(key);
        if (it == r.resume.end()) return;
        // A lower range means that the writer restarted its numbering under the same id.
        if (it->second - 1 <= h.last_seq) {
            st.next_seq = it->second;
            const auto end = st.pending.lower_bound(st.next_seq);
            r.stats.duplicates += static_cast<std::uint64_t>(std::distance(st.pending.begin(), end));
            st.pending.erase(st.pending.begin(), end);
            drop_incomplete_before(r, st, st.next_seq);
        }
        r.resume.erase(it);
    }

    /// Delivers the history of matching local writers to durable readers created after the samples.
    void replay_local_history(Deferred& out) {
        for (auto& reader : readers) {
            LocalReader& r = reader.second;
            if (!r.replay_local) continue;
            r.replay_local = false;
            for (const auto& writer : writers) {
                const LocalWriter& w = writer.second;
                if (r.topic != w.topic || r.type != w.type || !compatible(w.qos, r.qos)) continue;
                for (const StoredSample& s : w.history) {
                    deliver(r, SampleInfo{id, w.id, s.seq, s.timestamp_ns}, s.payload, out);
                }
            }
        }
    }

    void receive_sample(LocalReader& r, std::uint64_t pid, const Data& d, const Payload& payload, TimePoint now,
                        Deferred& out) {
        const WriterKey key{pid, d.writer_id};
        auto [it, inserted] = r.remotes.try_emplace(key);
        RemoteWriterState& st = it->second;
        if (inserted) {
            st.awaiting_range = is_durable(r.qos);
            st.next_seq = d.seq;
        }
        st.last_rx = now;
        st.deadline_flagged = false;
        drop_incomplete(r, st, d.seq);
        const SampleInfo info{pid, d.writer_id, d.seq, d.timestamp_ns};

        if (r.qos.reliability == Reliability::BestEffort) {
            if (d.seq < st.next_seq) {
                ++r.stats.duplicates;
                return;
            }
            drop_incomplete_before(r, st, d.seq);
            note_lost(r, pid, d.seq - st.next_seq, out);
            st.next_seq = d.seq + 1;
            deliver(r, info, payload, out);
            return;
        }

        st.known_last = std::max(st.known_last, d.seq);
        if (st.pending.count(d.seq) != 0 || (!st.awaiting_range && d.seq < st.next_seq)) {
            ++r.stats.duplicates;
        } else if (!st.awaiting_range && d.seq == st.next_seq) {
            deliver(r, info, payload, out);
            ++st.next_seq;
            drain_pending(r, key, st, out);
        } else if (st.pending.size() < kMaxPending) {
            st.pending.emplace(d.seq, Pending{d.timestamp_ns, payload});
        }
        maybe_nack(r, key, st, now);
    }

    void handle_data(std::uint64_t pid, Data& d, TimePoint now, Deferred& out) {
        const Payload payload = std::make_shared<const Bytes>(std::move(d.payload));
        for (auto& entry : readers) {
            LocalReader& r = entry.second;
            if (r.topic != d.topic || r.type != d.type_name) continue;
            if (r.qos.reliability == Reliability::Reliable && !d.reliable) continue;
            receive_sample(r, pid, d, payload, now, out);
        }
    }

    void handle_data_frag(std::uint64_t pid, DataFrag& f, TimePoint now, Deferred& out) {
        if (f.total_size > config.max_sample_size) return;
        for (auto& entry : readers) {
            LocalReader& r = entry.second;
            if (r.topic != f.topic || r.type != f.type_name) continue;
            if (r.qos.reliability == Reliability::Reliable && !f.reliable) continue;

            const WriterKey key{pid, f.writer_id};
            auto [it, inserted] = r.remotes.try_emplace(key);
            RemoteWriterState& st = it->second;
            if (inserted) {
                st.awaiting_range = is_durable(r.qos);
                st.next_seq = f.seq;
            }
            st.last_rx = now;
            st.deadline_flagged = false;
            if (r.qos.reliability == Reliability::Reliable) st.known_last = std::max(st.known_last, f.seq);

            if (already_have(st, r.qos, f.seq)) {
                ++r.stats.duplicates;
                continue;
            }
            if (r.qos.reliability == Reliability::BestEffort && f.seq > st.next_seq) {
                drop_incomplete_before(r, st, f.seq);
            }

            auto assembled = accept_fragment(r, st, f, now);
            if (!assembled) {
                if (r.qos.reliability == Reliability::Reliable) maybe_nack(r, key, st, now);
                continue;
            }
            Data d{f.writer_id, f.seq, f.timestamp_ns, f.reliable, f.topic, f.type_name, std::move(*assembled)};
            const Payload payload = std::make_shared<const Bytes>(std::move(d.payload));
            receive_sample(r, pid, d, payload, now, out);
        }
    }

    void handle_heartbeat(std::uint64_t pid, const Heartbeat& h, TimePoint now, Deferred& out) {
        if (h.first_seq == 0 || h.first_seq > h.last_seq) return;  // no writer sends an empty range
        for (auto& entry : readers) {
            LocalReader& r = entry.second;
            if (r.qos.reliability != Reliability::Reliable) continue;
            if (r.topic != h.topic || r.type != h.type_name) continue;

            const WriterKey key{pid, h.writer_id};
            auto [it, inserted] = r.remotes.try_emplace(key);
            RemoteWriterState& st = it->second;
            if (inserted) {
                st.awaiting_range = is_durable(r.qos);
                st.next_seq = h.last_seq + 1;
                st.last_rx = now;
            }
            if (st.awaiting_range) begin_replay(r, key, st, h);
            skip_to(r, key, st, h.first_seq, out);
            st.known_last = std::max(st.known_last, h.last_seq);
            maybe_nack(r, key, st, now);
        }
    }

    void handle_nack(std::uint64_t pid, const Nack& n) {
        const auto it = writers.find(n.writer_id);
        if (it == writers.end()) return;
        LocalWriter& w = it->second;
        const std::optional<PeerAddress> address = repair_address(pid, w);
        for (const std::uint64_t seq : n.seqs) {
            if (w.history.empty() || seq < w.history.front().seq || seq > w.history.back().seq) continue;
            StoredSample& s = w.history[static_cast<std::size_t>(seq - w.history.front().seq)];
            // A repeated request means the unicast repair did not arrive (lost or filtered): use the group.
            repair_sample(w, s, pid, address);
        }
    }

    void handle_frag_nack(std::uint64_t pid, const FragNack& n) {
        const auto it = writers.find(n.writer_id);
        if (it == writers.end()) return;
        LocalWriter& w = it->second;
        if (w.history.empty() || n.seq < w.history.front().seq || n.seq > w.history.back().seq) return;
        StoredSample& s = w.history[static_cast<std::size_t>(n.seq - w.history.front().seq)];
        repair_fragments(w, s, pid, n.fragments, repair_address(pid, w));
    }

    void drop_remote(std::uint64_t pid, Deferred& out) {
        const auto it = remotes.find(pid);
        if (it == remotes.end()) return;
        emit(Event{EventKind::ParticipantLost, pid, it->second.info.name, {}, 0}, out);
        remotes.erase(it);
        for (auto& entry : readers) {
            LocalReader& r = entry.second;
            for (auto s = r.remotes.begin(); s != r.remotes.end();) {
                if (s->first.first != pid) {
                    ++s;
                    continue;
                }
                if (is_durable(r.qos) && !s->second.awaiting_range) {
                    if (r.resume.size() >= kMaxResume) r.resume.erase(r.resume.begin());
                    r.resume[s->first] = s->second.next_seq;
                }
                drop_all_incomplete(r, s->second);
                s = r.remotes.erase(s);
            }
        }
    }

    /// A participant that said BYE does not come back with the same sequence numbers.
    void forget_resume(std::uint64_t pid) {
        for (auto& entry : readers) {
            auto& resume = entry.second.resume;
            resume.erase(resume.lower_bound(WriterKey{pid, 0}),
                         resume.upper_bound(WriterKey{pid, std::numeric_limits<std::uint32_t>::max()}));
        }
    }

    void handle_announce(std::uint64_t pid, Announce& a, TimePoint now, Deferred& out) {
        const auto it = remotes.find(pid);
        const bool is_new = it == remotes.end();
        RemoteEntry& entry = is_new ? remotes[pid] : it->second;
        entry.info.id = pid;
        entry.info.name = a.name;
        entry.info.lease = std::chrono::milliseconds{a.lease_ms};
        entry.info.endpoints = std::move(a.endpoints);
        entry.last_seen = now;
        entry.address = transport->last_source();
        if (is_new) {
            emit(Event{EventKind::ParticipantDiscovered, pid, entry.info.name, {}, 0}, out);
            next_announce = now;  // answer newcomers promptly
        }
    }

    void handle_packet(Packet& p, TimePoint now, Deferred& out) {
        if (p.participant_id == id) return;  // own multicast echo
        const auto known = remotes.find(p.participant_id);
        if (known != remotes.end()) known->second.last_seen = now;

        if (auto* a = std::get_if<Announce>(&p.body)) {
            handle_announce(p.participant_id, *a, now, out);
        } else if (std::holds_alternative<Bye>(p.body)) {
            drop_remote(p.participant_id, out);
            forget_resume(p.participant_id);
        } else if (auto* d = std::get_if<Data>(&p.body)) {
            handle_data(p.participant_id, *d, now, out);
        } else if (auto* f = std::get_if<DataFrag>(&p.body)) {
            handle_data_frag(p.participant_id, *f, now, out);
        } else if (const auto* h = std::get_if<Heartbeat>(&p.body)) {
            handle_heartbeat(p.participant_id, *h, now, out);
        } else if (const auto* n = std::get_if<Nack>(&p.body)) {
            if (n->target == id) handle_nack(p.participant_id, *n);
        } else if (const auto* fn = std::get_if<FragNack>(&p.body)) {
            if (fn->target == id) handle_frag_nack(p.participant_id, *fn);
        }
    }

    // ---- periodic work --------------------------------------------------------

    void run_timers(TimePoint now, Deferred& out) {
        if (now >= next_announce) send_announce(now);
        replay_local_history(out);

        for (auto& entry : writers) {
            LocalWriter& w = entry.second;
            if (w.qos.reliability != Reliability::Reliable || w.history.empty() || now < w.next_heartbeat) continue;
            w.next_heartbeat = now + config.heartbeat_period;
            if (has_remote_reader(w)) {
                send_packet(Packet{id, Heartbeat{w.id, w.history.front().seq, w.history.back().seq, w.topic, w.type}});
            }
        }

        std::vector<std::uint64_t> expired;
        for (const auto& entry : remotes) {
            if (now - entry.second.last_seen > entry.second.info.lease) expired.push_back(entry.first);
        }
        for (const std::uint64_t pid : expired) drop_remote(pid, out);

        for (auto& entry : readers) {
            LocalReader& r = entry.second;
            for (auto& state : r.remotes) {
                RemoteWriterState& st = state.second;
                if (r.qos.reliability == Reliability::Reliable) maybe_nack(r, state.first, st, now);
                if (r.qos.deadline.count() > 0 && !st.deadline_flagged && now - st.last_rx > r.qos.deadline) {
                    st.deadline_flagged = true;
                    ++r.stats.deadline_missed;
                    emit(Event{EventKind::DeadlineMissed, state.first.first, remote_name(state.first.first), r.topic, 1},
                         out);
                }
            }
        }
    }

    // ---- public operations ----------------------------------------------------

    std::size_t spin_once(std::chrono::milliseconds timeout) {
        std::optional<Bytes> datagram = transport->receive(timeout);
        std::size_t processed = 0;
        Deferred out;
        {
            std::scoped_lock lock(mutex);
            const TimePoint now = clock->now();
            while (datagram) {
                ++processed;
                if (auto packet = decode(*datagram)) {
                    ++stats.packets_in;
                    handle_packet(*packet, now, out);
                } else {
                    ++stats.malformed;
                }
                if (processed >= kMaxBatch) break;
                datagram = transport->receive(std::chrono::milliseconds{0});
            }
            run_timers(now, out);
        }
        for (const auto& f : out) f();
        return processed;
    }

    std::uint64_t write(std::uint32_t writer_id, Bytes data) {
        if (data.size() > config.max_sample_size) throw std::length_error("sample exceeds max_sample_size");
        Deferred out;
        std::uint64_t seq = 0;
        {
            std::scoped_lock lock(mutex);
            const auto it = writers.find(writer_id);
            if (it == writers.end()) throw std::invalid_argument("unknown writer");
            replay_local_history(out);  // keeps older samples ahead of this one
            LocalWriter& w = it->second;
            const std::int64_t ts = timestamp_ns(clock->now());
            seq = w.next_seq++;
            ++w.stats.published;
            const Payload payload = std::make_shared<const Bytes>(std::move(data));
            const bool reliable = w.qos.reliability == Reliability::Reliable;
            if (reliable) {
                w.history.push_back(StoredSample{seq, ts, payload, {}, {}});
                while (w.history.size() > w.qos.history_depth) w.history.pop_front();
            }
            for (auto& entry : readers) {
                LocalReader& r = entry.second;
                if (r.topic == w.topic && r.type == w.type && compatible(w.qos, r.qos)) {
                    deliver(r, SampleInfo{id, w.id, seq, ts}, payload, out);
                }
            }
            if (has_remote_reader(w)) send_sample(w, seq, ts, *payload);
        }
        for (const auto& f : out) f();
        return seq;
    }

    std::size_t matched_readers(std::uint32_t writer_id) const {
        std::scoped_lock lock(mutex);
        const LocalWriter& w = find_writer(writer_id);
        std::size_t n = 0;
        for (const auto& entry : readers) {
            const LocalReader& r = entry.second;
            if (r.topic == w.topic && r.type == w.type && compatible(w.qos, r.qos)) ++n;
        }
        for (const auto& entry : remotes) {
            for (const EndpointInfo& e : entry.second.info.endpoints) {
                if (e.kind == EndpointKind::Reader && e.topic == w.topic && e.type_name == w.type &&
                    compatible(w.qos, e.qos)) {
                    ++n;
                }
            }
        }
        return n;
    }

    std::size_t matched_writers(std::uint32_t reader_id) const {
        std::scoped_lock lock(mutex);
        const LocalReader& r = find_reader(reader_id);
        std::size_t n = 0;
        for (const auto& entry : writers) {
            const LocalWriter& w = entry.second;
            if (r.topic == w.topic && r.type == w.type && compatible(w.qos, r.qos)) ++n;
        }
        for (const auto& entry : remotes) {
            for (const EndpointInfo& e : entry.second.info.endpoints) {
                if (e.kind == EndpointKind::Writer && e.topic == r.topic && e.type_name == r.type &&
                    compatible(e.qos, r.qos)) {
                    ++n;
                }
            }
        }
        return n;
    }

    const LocalWriter& find_writer(std::uint32_t writer_id) const {
        const auto it = writers.find(writer_id);
        if (it == writers.end()) throw std::invalid_argument("unknown writer");
        return it->second;
    }

    const LocalReader& find_reader(std::uint32_t reader_id) const {
        const auto it = readers.find(reader_id);
        if (it == readers.end()) throw std::invalid_argument("unknown reader");
        return it->second;
    }
};

Participant::Participant(std::unique_ptr<Transport> transport, Config config)
    : impl_(std::make_unique<Impl>(std::move(transport), std::move(config))) {
    std::scoped_lock lock(impl_->mutex);
    impl_->send_announce(impl_->clock->now());
}

Participant::~Participant() {
    stop();
    std::scoped_lock lock(impl_->mutex);
    impl_->send_packet(Packet{impl_->id, Bye{}});
}

void Participant::set_event_handler(EventHandler handler) {
    std::scoped_lock lock(impl_->mutex);
    impl_->event_handler = handler ? std::make_shared<const EventHandler>(std::move(handler)) : nullptr;
}

void Participant::start() {
    if (impl_->thread.joinable()) return;
    impl_->running = true;
    impl_->thread = std::thread([impl = impl_.get()] {
        while (impl->running) impl->spin_once(std::chrono::milliseconds{5});
    });
}

void Participant::stop() {
    impl_->running = false;
    if (impl_->thread.joinable()) impl_->thread.join();
}

std::size_t Participant::spin_once(std::chrono::milliseconds timeout) { return impl_->spin_once(timeout); }

std::uint64_t Participant::id() const noexcept { return impl_->id; }

std::vector<RemoteParticipant> Participant::remote_participants() const {
    std::scoped_lock lock(impl_->mutex);
    const TimePoint now = impl_->clock->now();
    std::vector<RemoteParticipant> out;
    for (const auto& entry : impl_->remotes) {
        RemoteParticipant p = entry.second.info;
        p.age = std::chrono::duration_cast<std::chrono::milliseconds>(now - entry.second.last_seen);
        out.push_back(std::move(p));
    }
    return out;
}

ParticipantStats Participant::stats() const {
    std::scoped_lock lock(impl_->mutex);
    return impl_->stats;
}

std::uint32_t Participant::add_writer(const std::string& topic, const std::string& type_name, Qos qos) {
    validate_endpoint(topic, type_name, qos);
    std::scoped_lock lock(impl_->mutex);
    LocalWriter w;
    w.id = impl_->next_endpoint_id++;
    w.topic = topic;
    w.type = type_name;
    w.qos = qos;
    const std::uint32_t writer_id = w.id;
    impl_->writers.emplace(writer_id, std::move(w));
    impl_->send_announce(impl_->clock->now());
    return writer_id;
}

void Participant::remove_writer(std::uint32_t writer_id) noexcept {
    std::scoped_lock lock(impl_->mutex);
    if (impl_->writers.erase(writer_id) != 0) impl_->send_announce(impl_->clock->now());
}

std::uint64_t Participant::write(std::uint32_t writer_id, Bytes payload) {
    return impl_->write(writer_id, std::move(payload));
}

std::uint32_t Participant::add_reader(const std::string& topic, const std::string& type_name, Qos qos,
                                      RawHandler handler) {
    validate_endpoint(topic, type_name, qos);
    if (!handler) throw std::invalid_argument("reader handler must not be empty");
    std::scoped_lock lock(impl_->mutex);
    LocalReader r;
    r.id = impl_->next_endpoint_id++;
    r.topic = topic;
    r.type = type_name;
    r.qos = qos;
    r.replay_local = is_durable(qos);
    r.handler = std::make_shared<const RawHandler>(std::move(handler));
    const std::uint32_t reader_id = r.id;
    impl_->readers.emplace(reader_id, std::move(r));
    impl_->send_announce(impl_->clock->now());
    return reader_id;
}

void Participant::remove_reader(std::uint32_t reader_id) noexcept {
    std::scoped_lock lock(impl_->mutex);
    const auto it = impl_->readers.find(reader_id);
    if (it == impl_->readers.end()) return;
    // Return the reassembly budget held by samples this reader never completed.
    for (auto& remote : it->second.remotes) impl_->drop_all_incomplete(it->second, remote.second);
    impl_->readers.erase(it);
    impl_->send_announce(impl_->clock->now());
}

std::size_t Participant::matched_readers(std::uint32_t writer_id) const { return impl_->matched_readers(writer_id); }

std::size_t Participant::matched_writers(std::uint32_t reader_id) const { return impl_->matched_writers(reader_id); }

WriterStats Participant::writer_stats(std::uint32_t writer_id) const {
    std::scoped_lock lock(impl_->mutex);
    return impl_->find_writer(writer_id).stats;
}

ReaderStats Participant::reader_stats(std::uint32_t reader_id) const {
    std::scoped_lock lock(impl_->mutex);
    return impl_->find_reader(reader_id).stats;
}

}  // namespace ldds
