// SPDX-License-Identifier: BUSL-1.1
// Exercise the client ledger and full-range key draws without a preload.
#include "sparse_acks.hpp"
#include <iostream>
#include <sstream>

namespace {
void require(bool condition) {
    if (!condition)
        throw std::logic_error("sparse ledger mismatch");
}

void boundaries() {
    constexpr uint64_t last = 99999999999ULL;
    bench::SparseAcks ledger(1, 5);
    // Three IDs collide in the last slot and wrap past the start.
    for (auto id : {last, last-10, last-20, uint64_t{0}})
        require(!ledger.get(0,id));
    ledger.accept(0,last,1);
    ledger.accept(0,last-10,2);
    ledger.accept(0,last-20,3);
    ledger.accept(0,0,4);
    ledger.accept(0,last,5);
    require(ledger.get(0,last)==5 && ledger.get(0,last-10)==2 && ledger.get(0,last-20)==3);
    require(!ledger.get(0,last-30) && ledger.get(0,0)==4 && ledger.finish()==4);
    std::ostringstream out;
    ledger.write(out);
    require(out.str()=="CHANGES 0 0 4 99999999979 3 99999999989 2 99999999999 5\n");

    bench::SparseAcks maximum(64,bench::SparseAcks::max_operations);
    maximum.accept(63,last,bench::SparseAcks::max_operations);
    require(maximum.get(63,last)==bench::SparseAcks::max_operations);
    require(maximum.finish()==1);
    bench::SparseEpoch epoch;
    epoch.index = bench::SparseEpoch::limit - 1;
    std::ostringstream final;
    maximum.write(final,epoch.base());
    require(final.str()=="CHANGES 0 99999999999 8796093022208\n");
    require(epoch.seed()+1042+63 < UINT32_MAX);
    std::stringstream prior;
    auto append = [&](uint64_t v) {
        for (unsigned i = 0; i < 8; ++i)
            prior.put(char(v >> (i*8)));
    };
    for (auto n : std::array<uint64_t,9>{1,epoch.index,4,last+1,16,513,1,0,0})
        append(n);
    for (size_t i = 0; i < 513; ++i)
        append(i==15 ? epoch.base()-bench::SparseAcks::max_operations+16 : 0);
    epoch.load(prior,4,last+1,16,513,1,0,0);
    require(epoch.prior.size()==513 && epoch.prior[15]==epoch.base()-4194304+16);
}

void simulate(uint64_t keys, unsigned lanes, uint64_t operations, uint64_t hot) {
    bench::SparseAcks ledger(lanes,operations);
    uint64_t reads = 0, updated = 0, seen = 0;
    for (unsigned i = 0; i < lanes; ++i) {
        std::mt19937 rng(42+i), cohort(1042+i);
        for (uint64_t j = i; j < operations; j += lanes) {
            auto draw = bench::draw_key(rng,keys);
            bool popular = hot && cohort()%100 < 90;
            auto count = popular ? hot : keys-hot;
            auto id = (popular ? 0 : hot) + draw%(count/lanes)*lanes+i;
            if (rng()%100 < 85) {
                ++reads;
                auto version = ledger.get(i,id);
                updated += version != 0;
                seen += version;
            } else {
                ledger.accept(i,id,j+1);
            }
        }
    }
    std::cout << reads << ' ' << updated << ' ' << seen << ' ' << ledger.finish() << '\n';
    ledger.write(std::cout);
}
} // namespace

int main() {
    boundaries();
    simulate(4294967295ULL, 5, 2039, 0);
    simulate(4294967296ULL, 16, 2021, 128);
    simulate(100000000000ULL, 16, 960000, 0);
    simulate(100000000000ULL, 64, 960000, 4096);
    return std::cout ? 0 : 1;
}
