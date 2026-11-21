// Exercises split_hot_range on random hot ranges: the pieces it emits
// cover the range in order with their loads, number 2 ... max_pieces (1 for a
// single chunk), are each a single chunk or lighter than the cap but the last,
// and the last is lighter than the target plus the heaviest chunk whenever
// max_pieces is the load over the per-DPU share and that is 2 or more.
//
//   split_hot_range_test_<target> [nr_trials] [seed]

#include "common.h"
#include "host_params.hpp"
#include "pairs_range.hpp"
#include "split_hot_range.hpp"

#include <algorithm>
#include <cstdint>
#include <cstdlib>
#include <iostream>
#include <random>
#include <vector>


namespace
{

unsigned nr_failures = 0;

void fail(unsigned trial, const char* what)
{
    std::cout << "FAIL trial " << trial << ": " << what << std::endl;
    nr_failures++;
}

struct Piece {
    size_t begin, end;  // indices into the pairs of the trial
    KeyRange key_range;
    uint32_t load;
};

}  // namespace

int main(int argc, char* argv[])
{
    const unsigned nr_trials = argc > 1 ? static_cast<unsigned>(std::atoi(argv[1])) : 20000;
    const unsigned seed = argc > 2 ? static_cast<unsigned>(std::atoi(argv[2])) : 1;
    std::mt19937_64 rng{seed};

    for (unsigned trial = 0; trial < nr_trials; trial++) {
        // 1..40 chunks, the last possibly partial
        const size_t nr_pairs = KVPairsChunkSize * (rng() % 40) + 1 + rng() % KVPairsChunkSize;
        std::vector<KVPair> pairs(nr_pairs);
        for (size_t i = 0; i < nr_pairs; i++) {
            pairs[i] = {static_cast<key_uint64_t>(i * 3 + 1), 0};
        }
        const size_t nr_chunks = (nr_pairs + KVPairsChunkSize - 1) / KVPairsChunkSize;
        std::vector<uint32_t> loads(nr_chunks);
        for (uint32_t& load : loads) {
            const unsigned kind = static_cast<unsigned>(rng() % 8);
            load = kind == 0 ? 0 : kind == 1 ? static_cast<uint32_t>(rng() % 5000) : static_cast<uint32_t>(rng() % 300);
        }
        uint32_t total = 0, heaviest = 0;
        for (const uint32_t load : loads) {
            total += load;
            heaviest = std::max(heaviest, load);
        }
        const uint32_t share = 1 + static_cast<uint32_t>(rng() % std::max<uint32_t>(1, total / 2 + 1));
        const dpu_id_t max_pieces = std::max<dpu_id_t>(2, static_cast<dpu_id_t>(total / share));
        const uint32_t cap = 2 * share;
        const key_uint64_t hot_max_key = pairs.back().key + 1;

        const ChunkedPairsRange hot{PairsRange{pairs.data(), pairs.data() + nr_pairs}, loads.data()};
        std::vector<Piece> got;
        const dpu_id_t emit_count = split_hot_range(hot, total, max_pieces, cap, hot_max_key,
            [&](PairsRange pr, KeyRange kr, uint32_t load) {
                got.push_back({static_cast<size_t>(pr.begin() - pairs.data()), static_cast<size_t>(pr.end() - pairs.data()), kr, load});
            });

        if (emit_count != got.size()) {
            fail(trial, "the count returned differs from the pieces emitted");
        }
        if (got.size() > max_pieces) {
            fail(trial, "more pieces than max_pieces");
        }
        if (nr_chunks >= 2 ? got.size() < 2 : got.size() != 1) {
            fail(trial, "too few pieces");
        }
        if (got.empty() || got.front().begin != 0 || got.back().end != nr_pairs) {
            fail(trial, "the pieces do not span the range");
            continue;
        }
        uint32_t sum = 0;
        for (size_t i = 0; i < got.size(); i++) {
            const Piece& piece = got[i];
            if (piece.begin >= piece.end || piece.begin % KVPairsChunkSize != 0 || (i + 1 < got.size() && got[i + 1].begin != piece.end)) {
                fail(trial, "the pieces are not contiguous runs of whole chunks");
                break;
            }
            uint32_t load = 0;
            for (size_t c = piece.begin / KVPairsChunkSize; c < (piece.end + KVPairsChunkSize - 1) / KVPairsChunkSize; c++) {
                load += loads[c];
            }
            if (load != piece.load) {
                fail(trial, "a piece's load is not that of its chunks");
            }
            sum += load;
            const key_uint64_t key_end = i + 1 < got.size() ? pairs[piece.end].key - 1 : hot_max_key;
            if (piece.key_range.begin != pairs[piece.begin].key || piece.key_range.end != key_end) {
                fail(trial, "a piece's key range does not match its pairs");
            }
            const bool single_chunk = piece.end - piece.begin <= KVPairsChunkSize;
            if (i + 1 < got.size() && !single_chunk && piece.load >= cap) {
                fail(trial, "a piece but the last is neither a single chunk nor lighter than the cap");
            }
        }
        if (sum != total) {
            fail(trial, "the loads of the pieces do not sum to the total");
        }
        if (total / share >= 2) {
            const uint32_t target = (total + max_pieces - 1) / max_pieces;
            if (got.back().load >= target + heaviest) {
                fail(trial, "the last piece is as heavy as the target plus the heaviest chunk");
            }
        }
    }

    std::cout << (nr_failures == 0 ? "PASS" : "FAIL") << " (" << nr_trials << " trials, " << nr_failures << " failures)" << std::endl;
    return nr_failures == 0 ? 0 : 1;
}
