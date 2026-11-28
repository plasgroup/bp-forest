// The range counts of the B+-Forest experiments on the CPU: the pairs in a std::map, and every
// query counting the pairs of its key range [lkey, rkey] whose value equals the low byte of lkey,
// as B+-Forest's range count does. The queries are taken apart before the timing, and the batches
// run one after another, each split evenly among the threads, which stay for the whole run, placed
// on the NUMA nodes in turn. The files are read on node 0, as B+-Forest's host
// reads them, and the memory is interleaved over the nodes.
//
// Usage: std_map_range_count -i <pairs> -w <queries> [options]
//   <pairs> is sorted by key. The standard output gets a CSV row (batch, queries, nanoseconds) per
//   batch. With --verify, every batch's results are compared, untimed, with those of B+-Forest's
//   reference (InitData), as host_app_upmem --verify does.
#include "benchmark.hpp"
#include "database.hpp"
#include "filesystem.hpp"
#include "numa_affinity.hpp"
#include "parallel.hpp"
#include "pimtree_query.hpp"

#include <cmdline.h>

#include <numa.h>

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <fstream>
#include <iostream>
#include <map>
#include <optional>
#include <ranges>
#include <span>
#include <string>
#include <system_error>
#include <utility>
#include <vector>

struct RangeCount {
    int64_t lkey, rkey, needle;
};

//! @return the first `max` operations of the file at `path`, or all of them if it has fewer
static std::vector<operation> read_ops(const std::string& path, size_t max)
{
    std::ifstream f(path, std::ios::binary);
    if (!f) {
        std::cerr << "cannot open file: " << path << std::endl;
        std::exit(1);
    }
    std::vector<operation> ops(std::min(max, static_cast<size_t>(FileSystem::file_size(path)) / sizeof(operation)));
    f.read(reinterpret_cast<char*>(ops.data()), static_cast<std::streamsize>(sizeof(operation) * ops.size()));
    return ops;
}

class RangeCounter : public ParallelManager<RangeCounter>
{
    const std::map<int64_t, int64_t>& pairs;
    const NUMA::Topology topology;
    std::span<const RangeCount> batch;
    std::span<uint64_t> results;

    void set_affinity(unsigned tid)
    {
        NUMA::set_compact_affinity(tid, topology);
    }

    void count(unsigned tid)
    {
        const size_t n = batch.size(), lo = n * tid / get_parallelism(), hi = n * (tid + 1) / get_parallelism();
        for (size_t i = lo; i < hi; i++) {
            const RangeCount& q = batch[i];
            uint64_t count = 0;
            for (auto it = pairs.lower_bound(q.lkey); it != pairs.end() && it->first <= q.rkey; ++it) {
                count += it->second == q.needle;
            }
            results[i] = count;
        }
    }

public:
    using ParallelManager::get_parallelism;

    RangeCounter(unsigned nr_threads, const std::map<int64_t, int64_t>& pairs)
        : ParallelManager(nr_threads), pairs{pairs}
    {
        parallel_run(&RangeCounter::set_affinity);
    }

    //! writes to res[i] the count of qrys[i]
    void run(std::span<const RangeCount> qrys, std::span<uint64_t> res)
    {
        batch = qrys;
        results = res;
        parallel_run(&RangeCounter::count);
    }
};

//! B+-Forest's reference (InitData), answering the range counts of a batch on several threads
class ParallelOracle : public ParallelManager<ParallelOracle>
{
    InitData db;
    std::span<const RangeCountQuery> batch;
    std::span<uint64_t> results;

    void range_count(unsigned tid)
    {
        const size_t n = batch.size(), lo = n * tid / get_parallelism(), hi = n * (tid + 1) / get_parallelism();
        db.batch_range_count(hi - lo, batch.data() + lo, results.data() + lo);
    }

public:
    ParallelOracle(unsigned nr_threads, const std::string& init_file)
        : ParallelManager(nr_threads), db{init_file} {}

    //! writes to res[i] the count of qrys[i]
    void batch_range_count(std::span<const RangeCountQuery> qrys, std::span<uint64_t> res)
    {
        batch = qrys;
        results = res;
        parallel_run(&ParallelOracle::range_count);
    }
};

int main(int argc, char* argv[])
{
    cmdline::parser a;
    a.add<std::string>("init_file", 'i', "file path to the PIM-Tree init file of the pairs, sorted by key", true);
    a.add<size_t>("batch-size", 0, "num of queries in a batch", false, 5000000);
    a.add<std::string>("workload_file", 'w', "file path to the PIM-Tree workload file of the range count queries", true);
    a.add<size_t>("num_batches", 0, "num of batches", false, 30);
    a.add<unsigned>("threads", 't', "num of threads (0: as many as the hardware threads)", false, 0);
    a.add("verify", 'v', "verify the results");
    a.parse_check(argc, argv);
    const size_t batch = a.get<size_t>("batch-size"), nr_batches = a.get<size_t>("num_batches");

    if (numa_available() >= 0) {
        if (numa_run_on_node(0) != 0) {
            throw std::system_error{errno, std::generic_category(), "numa_run_on_node"};
        }
        numa_set_interleave_mask(numa_all_nodes_ptr);
    }

    const std::map<int64_t, int64_t> pairs = [&] {
        const std::vector<operation> init = read_ops(a.get<std::string>("init_file"), SIZE_MAX);
        const auto kvs = init | std::views::transform([](const operation& op) {
            return std::pair<const int64_t, int64_t>{op.tsk.i.key, op.tsk.i.value};
        });
        return std::map<int64_t, int64_t>(kvs.begin(), kvs.end());
    }();
    std::cerr << pairs.size() << " pairs" << std::endl;

    RangeCounter counter{a.get<unsigned>("threads"), pairs};
    std::cerr << counter.get_parallelism() << " threads" << std::endl;

    std::vector<RangeCount> qrys;
    std::vector<RangeCountQuery> oracle_qrys;
    {
        std::vector<operation> ops = read_ops(a.get<std::string>("workload_file"), batch * nr_batches);
        for (operation& op : ops) {
            qrys.push_back({op.tsk.s.lkey, op.tsk.s.rkey, op.tsk.s.lkey & 0xff});
            if (a.exist("verify")) {
                assign_query(oracle_qrys.emplace_back(), op);
            }
        }
    }

    std::optional<ParallelOracle> oracle;
    if (a.exist("verify")) {
        oracle.emplace(counter.get_parallelism(), a.get<std::string>("init_file"));
    }

    std::vector<uint64_t> results(batch), oracle_results(oracle ? batch : 0);
    std::cout << "batch,queries,ns" << std::endl;
    for (size_t b = 0; b * batch < qrys.size(); b++) {
        const std::span<const RangeCount> qs = std::span(qrys).subspan(b * batch, std::min(batch, qrys.size() - b * batch));
        const auto start = std::chrono::steady_clock::now();
        counter.run(qs, results);
        const auto ns = std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now() - start).count();
        std::cout << b << ',' << qs.size() << ',' << ns << std::endl;

        if (oracle) {
            const auto end = results.begin() + static_cast<ptrdiff_t>(qs.size());
            oracle->batch_range_count(std::span(oracle_qrys).subspan(b * batch, qs.size()), oracle_results);
            if (!std::equal(results.begin(), end, oracle_results.begin())) {
                const auto [got, expected] = std::mismatch(results.begin(), end, oracle_results.begin());
                std::cerr << "verification failed at query " << (got - results.begin()) << " of batch " << b << ": "
                          << *got << " != " << *expected << std::endl;
                return 1;
            }
        }
    }

    if (oracle) {
        std::cerr << "verified " << qrys.size() << " queries" << std::endl;
    }
}
