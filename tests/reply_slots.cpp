// SPDX-License-Identifier: BUSL-1.1
#include "reactor_group.hpp"
#include <thread>
using namespace tower;

namespace {
void check(bool ok) {
    if (!ok)
        throw std::runtime_error("reply slot test failed");
}

void reject(auto action) {
    try {
        action();
    } catch (const std::logic_error&) {
        return;
    }
    check(false);
}

void lifecycle() {
    ReactorGroup group(2, true);
    auto& owner = group.inboxes[1];
    auto slot = std::make_shared<ReplySlot>(0);
    ReplyTarget client;
    client.output.reserve(8201);
    auto* storage = client.output.data();
    // Refusal must leave the slot reusable, without taking the buffer.
    owner.inflight = Inbox::limit;
    check(!owner.post_slot(slot, {"GET", "blocked"}, false, true, nullptr, &client.output));
    check(!slot->busy() && !owner.loans && client.output.data() == storage);
    owner.inflight = 0;
    check(owner.post_slot(slot, {"GET", "key"}, false, true, nullptr, &client.output));
    check(slot->busy() && !slot->collect(client));
    reject([&] { owner.post_slot(slot, {"GET", "again"}, false, true); });
    check(owner.depth == 1 && owner.forwarded == 1 && owner.loans == 1);
    auto job = owner.pop();
    check(job && std::get<SharedReplySlot>(job->reply) == slot && job->spare.data() == storage);
    auto& target = slot->target;
    target.output.swap(job->spare);
    target.awaiting_reply = true;
    reject([&] { slot->publish(); });
    check(!slot->collect(client));
    target.output.assign(8192, 'x');
    target.awaiting_reply = false;
    --owner.inflight;
    slot->publish();
    check(slot->busy());
    reject([&] { slot->begin(); });
    reject([&] { slot->publish(); });
    check(slot->collect(client) && client.output.data() == storage && client.output == std::string(8192, 'x'));
    check(!slot->busy() && !slot->collect(client));
    job.reset();

    // A job can outlive a disconnected socket. A new connection starts
    // with a separate slot even if the server reuses the same descriptor.
    std::weak_ptr<ReplySlot> previous = slot;
    check(owner.post_slot(slot, {"SET", "key", "value"}, false, false));
    slot = std::make_shared<ReplySlot>(0);
    check(!previous.expired());
    job = owner.pop();
    auto& abandoned = std::get<SharedReplySlot>(job->reply);
    abandoned->target.output = "+OK\r\n";
    --owner.inflight;
    abandoned->publish();
    job.reset();
    check(previous.expired() && !slot->busy() && !slot->collect(client));
}

void across_owners() {
    ReactorGroup group(3, true);
    // Repost to a different owner immediately after acquire. A previous
    // owner may still be waking the socket or releasing its own reference.
    constexpr size_t requests = 10000;
    auto serve = [&](size_t id) {
        auto& inbox = group.inboxes[id];
        for (size_t n = id - 1; n < requests; n += 2) {
            std::optional<Forwarded> job;
            while (!(job = inbox.pop()))
                std::this_thread::yield();
            auto& slot = std::get<SharedReplySlot>(job->reply);
            check(slot->origin == 0 && slot->target.output.empty());
            slot->target.output = job->args.at(1) + std::string(n % 13 ? 2 : 8192, char(id));
            --inbox.inflight;
            slot->publish();
            group.inboxes[0].wake();
        }
    };
    std::jthread left(serve, 1), right(serve, 2);
    auto slot = std::make_shared<ReplySlot>(0);
    ReplyTarget client;
    for (size_t n = 0; n < requests; ++n) {
        auto id = 1 + n % 2;
        auto key = std::to_string(n);
        client.output = n % 3 ? "" : "+PONG\r\n";
        check(group.inboxes[id].post_slot(slot, {"GET", key}, false, true));
        while (!slot->collect(client))
            std::this_thread::yield();
        check(client.output == (n % 3 ? "" : "+PONG\r\n") + key + std::string(n % 13 ? 2 : 8192, char(id)));
    }
}
} // namespace

int main() {
    lifecycle();
    across_owners();
}
