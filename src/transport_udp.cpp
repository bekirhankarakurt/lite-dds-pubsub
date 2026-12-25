#include <arpa/inet.h>
#include <netinet/in.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <cerrno>
#include <cstring>
#include <stdexcept>

#include "ldds/transport.hpp"
#include "ldds/wire.hpp"

namespace ldds {
namespace {

[[noreturn]] void fail(const std::string& what) {
    throw std::runtime_error("udp transport: " + what + ": " + std::strerror(errno));
}

class Fd {
public:
    explicit Fd(int fd) noexcept : fd_(fd) {}
    Fd(const Fd&) = delete;
    Fd& operator=(const Fd&) = delete;
    ~Fd() {
        if (fd_ >= 0) ::close(fd_);
    }
    [[nodiscard]] int get() const noexcept { return fd_; }

private:
    int fd_;
};

in_addr parse_addr(const std::string& text, const char* what) {
    in_addr addr{};
    if (::inet_pton(AF_INET, text.c_str(), &addr) != 1) {
        throw std::runtime_error(std::string("udp transport: invalid ") + what + " address '" + text + "'");
    }
    return addr;
}

template <class T>
void set_option(int fd, int level, int name, const T& value, const char* what) {
    if (::setsockopt(fd, level, name, &value, sizeof value) != 0) fail(what);
}

/// Uses two sockets. The group socket shares the well-known port with every participant on the
/// host, so a unicast datagram to that port could reach any of them. Everything is therefore sent
/// from a second socket with a port of its own, which makes the source address a usable reply address.
class UdpTransport final : public Transport {
public:
    explicit UdpTransport(const UdpConfig& cfg)
        : fd_(::socket(AF_INET, SOCK_DGRAM, 0)), unicast_fd_(::socket(AF_INET, SOCK_DGRAM, 0)), buffer_(65536) {
        if (fd_.get() < 0 || unicast_fd_.get() < 0) fail("socket");
        const in_addr group = parse_addr(cfg.group, "group");
        const in_addr iface = parse_addr(cfg.interface_addr, "interface");

        const int one = 1;
        // A fragmented sample is a burst of datagrams; the default buffers drop most of it on loopback.
        const int buffer_bytes = 1 << 20;
        set_option(fd_.get(), SOL_SOCKET, SO_RCVBUF, buffer_bytes, "SO_RCVBUF");
        set_option(fd_.get(), SOL_SOCKET, SO_SNDBUF, buffer_bytes, "SO_SNDBUF");
        set_option(unicast_fd_.get(), SOL_SOCKET, SO_RCVBUF, buffer_bytes, "SO_RCVBUF");
        set_option(unicast_fd_.get(), SOL_SOCKET, SO_SNDBUF, buffer_bytes, "SO_SNDBUF");
        set_option(fd_.get(), SOL_SOCKET, SO_REUSEADDR, one, "SO_REUSEADDR");
#ifdef SO_REUSEPORT
        set_option(fd_.get(), SOL_SOCKET, SO_REUSEPORT, one, "SO_REUSEPORT");
#endif
        sockaddr_in local{};
        local.sin_family = AF_INET;
        local.sin_port = htons(cfg.port);
        local.sin_addr.s_addr = htonl(INADDR_ANY);
        if (::bind(fd_.get(), reinterpret_cast<const sockaddr*>(&local), sizeof local) != 0) fail("bind");

        ip_mreq membership{};
        membership.imr_multiaddr = group;
        membership.imr_interface = iface;
        set_option(fd_.get(), IPPROTO_IP, IP_ADD_MEMBERSHIP, membership, "IP_ADD_MEMBERSHIP");

        sockaddr_in own{};
        own.sin_family = AF_INET;
        own.sin_addr = iface;
        if (::bind(unicast_fd_.get(), reinterpret_cast<const sockaddr*>(&own), sizeof own) != 0) fail("bind unicast");
        set_option(unicast_fd_.get(), IPPROTO_IP, IP_MULTICAST_IF, iface, "IP_MULTICAST_IF");
        const auto ttl = static_cast<unsigned char>(cfg.ttl);
        set_option(unicast_fd_.get(), IPPROTO_IP, IP_MULTICAST_TTL, ttl, "IP_MULTICAST_TTL");
        const int unicast_ttl = std::max(cfg.ttl, 1);
        set_option(unicast_fd_.get(), IPPROTO_IP, IP_TTL, unicast_ttl, "IP_TTL");
        const unsigned char loop = 1;
        set_option(unicast_fd_.get(), IPPROTO_IP, IP_MULTICAST_LOOP, loop, "IP_MULTICAST_LOOP");

        dest_.sin_family = AF_INET;
        dest_.sin_port = htons(cfg.port);
        dest_.sin_addr = group;
    }

    bool send(const Bytes& datagram) override { return send_datagram(datagram, dest_); }

    bool send_to(const Bytes& datagram, const PeerAddress& to) override {
        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_port = htons(to.port);
        addr.sin_addr.s_addr = htonl(to.host);
        return send_datagram(datagram, addr);
    }

    std::optional<PeerAddress> last_source() const override { return last_source_; }

    std::optional<Bytes> receive(std::chrono::milliseconds timeout) override {
        std::array<pollfd, 2> pfds{};
        pfds[0].fd = unicast_fd_.get();
        pfds[0].events = POLLIN;
        pfds[1].fd = fd_.get();
        pfds[1].events = POLLIN;
        const int ready = ::poll(pfds.data(), pfds.size(), static_cast<int>(timeout.count()));
        if (ready <= 0) return std::nullopt;
        // Repairs first, so that a queued BYE does not overtake them.
        const int fd = pfds[0].revents != 0 ? pfds[0].fd : pfds[1].fd;
        sockaddr_in from{};
        socklen_t from_size = sizeof from;
        const ssize_t n =
            ::recvfrom(fd, buffer_.data(), buffer_.size(), 0, reinterpret_cast<sockaddr*>(&from), &from_size);
        if (n < 0) return std::nullopt;
        // Peers without a unicast socket send from the shared group port and cannot be addressed individually.
        last_source_.reset();
        if (from.sin_port != dest_.sin_port) {
            last_source_ = PeerAddress{ntohl(from.sin_addr.s_addr), ntohs(from.sin_port)};
        }
        return Bytes(buffer_.begin(), buffer_.begin() + n);
    }

private:
    [[nodiscard]] bool send_datagram(const Bytes& datagram, const sockaddr_in& to) const {
        const ssize_t n = ::sendto(unicast_fd_.get(), datagram.data(), datagram.size(), 0,
                                   reinterpret_cast<const sockaddr*>(&to), sizeof to);
        return n == static_cast<ssize_t>(datagram.size());
    }

    Fd fd_;          ///< receives group traffic
    Fd unicast_fd_;  ///< sends everything, receives unicast repairs
    sockaddr_in dest_{};
    std::optional<PeerAddress> last_source_;
    Bytes buffer_;
};

}  // namespace

std::unique_ptr<Transport> make_udp_transport(const UdpConfig& config) {
    return std::make_unique<UdpTransport>(config);
}

}  // namespace ldds
