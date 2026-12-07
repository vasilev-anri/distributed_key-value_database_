// Interoperability fixture, NOT a substitute for the distributed application.
// Uses the repository's actual codec, RequestHandler, KeyValueStore and
// StatusService over a real IPv6 UDP socket, without the OpenDHT dependency.
#include <array>
#include <cstdio>
#include <cstdlib>
#include <span>
#include <sys/socket.h>
#include <unistd.h>

#include "cluster/membership.h"
#include "node/request_handler.h"
#include "node/status_service.h"
#include "protocol/codec.h"
#include "storage/kv_store.h"
#include "utils/address.h"
#include "utils/unique_fd.h"

int main(int argc, char** argv) {
    const int requested = argc > 1 ? std::atoi(argv[1]) : 0;
    if (requested < 0 || requested > 65535) return 2;
    UniqueFD socket(::socket(AF_INET6, SOCK_DGRAM | SOCK_CLOEXEC, 0));
    if (!socket) { std::perror("socket"); return 1; }
    sockaddr_in6 address{};
    address.sin6_family = AF_INET6;
    address.sin6_addr = in6addr_loopback;
    address.sin6_port = htons(static_cast<unsigned short>(requested));
    if (::bind(socket.get(), reinterpret_cast<sockaddr*>(&address), sizeof address) < 0) {
        std::perror("bind"); return 1;
    }
    socklen_t size = sizeof address;
    ::getsockname(socket.get(), reinterpret_cast<sockaddr*>(&address), &size);
    cluster::Membership members(cluster::make_node(address));
    KeyValueStore store;
    RequestHandler requests(store);
    StatusService status(members, store, {});
    std::printf("%u\n", ntohs(address.sin6_port));
    std::fflush(stdout);
    std::array<std::byte, protocol::kMaxDatagramSize + 1> buffer{};
    while (true) {
        sockaddr_in6 client{};
        socklen_t client_size = sizeof client;
        const ssize_t n = ::recvfrom(socket.get(), buffer.data(), buffer.size(), 0,
                                    reinterpret_cast<sockaddr*>(&client), &client_size);
        if (n < 0) return 1;
        const auto frame = protocol::parse_datagram(std::span(buffer).first(static_cast<std::size_t>(n)));
        if (!frame) continue;
        auto response = status.handle(*frame);
        if (!response) {
            auto result = requests.handle(*frame);
            if (result) response = std::move(result->message);
        }
        if (response) ::sendto(socket.get(), response->data(), response->size(), 0,
                              reinterpret_cast<sockaddr*>(&client), client_size);
    }
}
