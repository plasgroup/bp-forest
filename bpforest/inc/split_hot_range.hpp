#pragma once

#include "common.h"
#include "host_params.hpp"
#include "pairs_range.hpp"

#include <cassert>
#include <cstdint>
#include <iterator>

template <typename PieceHook /* void(PairsRange, KeyRange, uint32_t load) */>
inline dpu_id_t split_hot_range(const ChunkedPairsRange& hot,
    uint32_t total_load, dpu_id_t max_pieces, uint32_t piece_cap, key_uint64_t hot_max_key,
    PieceHook&& emit)
{
    assert(max_pieces >= 2);
    const uint32_t target_load = (total_load + max_pieces - 1) / max_pieces;  // ceil

    dpu_id_t emit_count = 0;
    uint32_t acc_load = 0, emitted_load = 0;
    DataChunkIterator piece_begin = hot.begin();
    const DataChunkIterator hot_end = hot.end();
    const auto close_before = [&](DataChunkIterator end) {
        const KVPair* const pb = piece_begin->begin();
        const KVPair* const pe = end->begin();
        emit(PairsRange{pb, pe}, KeyRange{pb->key, pe->key - 1}, acc_load);
        emit_count++;
        emitted_load += acc_load;
        piece_begin = end;
        acc_load = 0;
    };

    for (DataChunkIterator chunk = hot.begin(); chunk != hot_end && emit_count + 1 < max_pieces; ++chunk) {
        const uint32_t cl = chunk->load();
        if (chunk != piece_begin && acc_load + cl >= piece_cap) {
            close_before(chunk);
            if (emit_count + 1 == max_pieces) {
                break;
            }
        }
        acc_load += cl;

        const DataChunkIterator next = std::next(chunk);
        if (acc_load >= target_load && next != hot_end) {
            close_before(next);
        }
    }
    if (emit_count == 0) {
        const DataChunkIterator last = std::prev(hot_end);
        if (last != piece_begin) {
            acc_load -= last->load();
            close_before(last);
        }
    }

    // the last piece: everything from piece_begin to the end of the hot
    const KVPair* const pb = piece_begin->begin();
    emit(PairsRange{pb, hot_end->begin()}, KeyRange{pb->key, hot_max_key}, total_load - emitted_load);
    emit_count++;

    return emit_count;
}
