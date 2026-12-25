// SPDX-License-Identifier: BUSL-1.1
#include "../ci/packed_stream.h"
#include "../ci/packed_work.h"
#include <array>
#include <stdexcept>
#include <vector>

static void check(bool valid) {
    if (!valid)
        throw std::logic_error("unbalanced NVMe/TCP stream");
}

static std::vector<uint8_t> capsule(uint8_t type, uint8_t header, size_t size) {
    std::vector<uint8_t> bytes(size);
    bytes[0] = type;
    bytes[2] = header;
    bytes[4] = size & 255;
    bytes[5] = size >> 8;
    return bytes;
}

int main() {
    // The next step must overwrite a discarded short call. A timed
    // syscall restores its enclosing submission when it returns.
    static work_log log{};
    work = &log;
    work_change(receiving, 10);
    work_change(outside, 20);
    work_finish(0, 0);
    check(!next_change && !log.count && !log.steps);
    auto initial = work_change(submission, 30);
    auto parent = work_change(aio_read_call, 40);
    work_change(parent, 50);
    work_change(initial, 60);
    work_finish(1, 0);
    work_finish(1, 1);
    check(log.count == 4 && log.steps == 2 && log.changes[0].at == 30);
    check(log.changes[1].kind == aio_read_call && log.changes[2].kind == submission);
    check(log.changes[3].step == 0 && !log.changes[3].kind);

    static wire_lane lanes[wire_controllers];
    wire_stream stream{};
    auto ic = capsule(0, 128, 128);
    wire_bytes(&stream, lanes, ic.data(), ic.size(), 1, 2);
    auto connect = capsule(4, 72, 1096);
    connect[3] = 72;
    connect[8] = 127;
    connect[12] = 1;
    connect[50] = 3;
    constexpr char nqn[] = "nqn.2025-01.io.towerdb:stall.4";
    memcpy(connect.data()+72+256, nqn, sizeof(nqn));
    for (auto& c : connect)
        wire_bytes(&stream, lanes, &c, 1, 3, 4);
    check(stream.queue == 51);

    // A write with bytes resembling a GET must not be decoded as a read.
    auto write = capsule(4, 72, 4168);
    write[8] = 1;
    auto read = capsule(4, 72, 72);
    read[8] = 2;
    read[10] = 13;
    read[12] = 1;
    read[48] = 42;
    read[56] = 2;
    memcpy(write.data()+72, read.data(), read.size());
    wire_bytes(&stream, lanes, write.data(), write.size(), 5, 6);
    check(!lanes[3].count);
    const auto prefix = stream.offset;
    std::array<iovec, 3> batch{{{read.data(), 6}, {read.data()+6, 66}, {read.data(), 72}}};
    wire_iov(&stream, lanes, batch.data(), batch.size(), 80, 7, 8);
    check(stream.used == 8 && lanes[3].count == 1);
    wire_bytes(&stream, lanes, read.data()+8, 64, 9, 10);
    check(!stream.used && lanes[3].count == 2);
    const uint64_t tag = 51 | 13ULL << 6 | 42ULL << 18 | 3ULL << 38;
    const auto& a = lanes[3].reads[0];
    const auto& b = lanes[3].reads[1];
    check(a.tag == tag && a.offset == prefix+72 && a.first == 7 && a.begin == 7 && a.end == 8);
    check(b.tag == tag && b.offset == prefix+144 && b.first == 7 && b.begin == 9 && b.end == 10);
    check(!lanes[0].count && !lanes[1].count && !lanes[2].count);

    // The header digest belongs to the same PDU even when received separately.
    auto digest = capsule(4, 72, 76);
    digest[1] = 1;
    digest[8] = 2;
    digest[12] = 1;
    wire_bytes(&stream, lanes, digest.data(), 72, 11, 12);
    check(lanes[3].count == 2);
    wire_bytes(&stream, lanes, digest.data()+72, 4, 13, 14);
    check(lanes[3].count == 3 && lanes[3].reads[2].begin == 13);
}
