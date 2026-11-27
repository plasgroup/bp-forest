#include "delimited_string.hpp"
#include "pimtree_query.hpp"
#include "workload_types.h"

#include "extendable_buffer.hpp"
#include "parallel.hpp"
#include "xoshiro256pp.hpp"

#include <cmdline.h>

#include <algorithm>
#include <array>
#include <chrono>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <fstream>
#include <initializer_list>
#include <ios>
#include <iostream>
#include <limits>
#include <numeric>
#include <optional>
#include <random>
#include <sstream>
#include <string>
#include <string_view>
#include <thread>
#include <type_traits>
#include <utility>
#include <vector>


template <class UIntType>
struct ZipfDistribution {
    using result_type = UIntType;

private:
    constexpr double h_integral(double x)
    {
        using std::log;
        const double log_x = log(x);
        return helper2((1.0 - skew) * log_x) * log_x;
    }
    constexpr double h(double x)
    {
        using std::exp;
        using std::log;
        return exp(-skew * log(x));
    }
    constexpr double h_integral_inv(double x)
    {
        using std::exp;
        using std::max;
        return exp(helper1(max({-1.0, x * (1 - skew)})) * x);
    }
    constexpr static double helper1(double x)
    {
        using std::abs;
        using std::log1p;
        if (abs(x) > 1e-8) {
            return log1p(x) / x;
        } else {
            return 1.0 - x * (0.5 - x * (1.0 / 3 - x / 4));
        }
    }
    constexpr static double helper2(double x)
    {
        using std::abs;
        using std::expm1;
        if (abs(x) > 1e-8) {
            return expm1(x) / x;
        } else {
            return 1.0 + x / 2 * (1.0 + x / 3 * (1.0 + x / 4));
        }
    }

    const size_t nr_elems;
    const double skew;
    const double h_integral_x1 = h_integral(1.5) - 1.0;
    const double h_integral_num_elements = h_integral(static_cast<double>(nr_elems) + 0.5);
    const double s = 2.0 - h_integral_inv(h_integral(2.5) - h(2.0));

    std::uniform_real_distribution<double> real_distribution{-h_integral_num_elements, -h_integral_x1};

public:
    ZipfDistribution(size_t nr_elems, double skew) : nr_elems{nr_elems}, skew{skew}
    {
        assert(nr_elems > 0);
        assert(skew >= 0);
    }

    template <class URBG>
    constexpr result_type operator()(URBG& g)
    {
        using std::clamp;
        using std::max;
        for (;;) {
            const double u = -real_distribution(g);
            const double x = h_integral_inv(u);
            const UIntType k = clamp<UIntType>(static_cast<UIntType>(x + 0.5), 1, nr_elems);
            const double k_double = static_cast<double>(k);

            if (k_double - x <= s || u >= h_integral(k_double + 0.5) - h(k_double)) {
                return UIntType{k - 1};
            }
        }
    }

    template <class URBG>
    constexpr result_type operator()(URBG& g, size_t /* idx_query */) { return (*this)(g); }
};


template <class UIntType>
struct DoubleZipfDistribution {
    using result_type = UIntType;

private:
    const UIntType peak_pos, shorter_side_len;
    const bool peak_in_lower_part;

    ZipfDistribution<UIntType> zipf;
    std::bernoulli_distribution coin;

public:
    DoubleZipfDistribution(size_t nr_elems, size_t peak_pos, double skew)
        : peak_pos{peak_pos}, shorter_side_len{std::min(peak_pos + 1u, nr_elems - peak_pos)},
          peak_in_lower_part{peak_pos < nr_elems / 2},
          zipf{nr_elems - shorter_side_len + 1u, skew}
    {
        assert(peak_pos < nr_elems);
    }

    template <class URBG>
    constexpr result_type operator()(URBG& g)
    {
        for (;;) {
            const auto zipf_result = zipf(g);
            if (zipf_result == 0) {
                if (coin(g)) {
                    return peak_pos;
                }
            } else if (zipf_result < shorter_side_len) {
                return (coin(g) ? peak_pos + zipf_result : peak_pos - zipf_result);
            } else {
                if (coin(g)) {
                    return (peak_in_lower_part ? peak_pos + zipf_result : peak_pos - zipf_result);
                }
            }
        }
    }

    template <class URBG>
    constexpr result_type operator()(URBG& g, size_t /* idx_query */) { return (*this)(g); }
};


struct StepSchedule {
private:
    size_t interval;
    std::vector<size_t> step_begins;

public:
    StepSchedule(size_t interval, size_t jitter, uint64_t jitter_seed, size_t nr_queries) : interval{interval}
    {
        assert(interval > 0);
        assert(jitter < interval);
        if (jitter != 0) {
            xoshiro256pp g{jitter_seed};
            for (size_t begin = 0; begin < nr_queries; begin += interval - jitter + g() % (2 * jitter + 1)) {
                step_begins.push_back(begin);
            }
        }
    }

    size_t step_of(size_t idx_query) const
    {
        return step_begins.empty()
                   ? idx_query / interval
                   : static_cast<size_t>(std::upper_bound(step_begins.cbegin(), step_begins.cend(), idx_query) - step_begins.cbegin()) - 1;
    }
};


template <class UIntType>
struct DriftingDoubleZipfDistribution {
    using result_type = UIntType;

private:
    const int64_t peak0, step, lo, hi;
    const StepSchedule schedule;
    std::vector<DoubleZipfDistribution<UIntType>> dists;

    constexpr int64_t fold(int64_t pos) const
    {
        const int64_t width = hi - lo;
        if (width == 0) {
            return lo;
        }
        int64_t offset = (pos - lo) % (2 * width);
        if (offset < 0) {
            offset += 2 * width;
        }
        return lo + (offset <= width ? offset : 2 * width - offset);
    }

public:
    DriftingDoubleZipfDistribution(size_t nr_elems, size_t peak_pos, double skew,
        int64_t step, int64_t lo, int64_t hi, const StepSchedule& schedule)
        : peak0{static_cast<int64_t>(peak_pos)}, step{step}, lo{lo}, hi{hi}, schedule{schedule}
    {
        assert(0 <= lo && lo <= hi && hi < static_cast<int64_t>(nr_elems));
        assert(lo <= peak0 && peak0 <= hi);
        dists.reserve(static_cast<size_t>(hi - lo + 1));
        for (int64_t pos = lo; pos <= hi; pos++) {
            dists.emplace_back(nr_elems, static_cast<size_t>(pos), skew);
        }
    }

    template <class URBG>
    result_type operator()(URBG& g, size_t idx_query)
    {
        const int64_t pos = fold(peak0 + step * static_cast<int64_t>(schedule.step_of(idx_query)));
        return dists[static_cast<size_t>(pos - lo)](g);
    }
};


template <class UIntType>
struct DegenerateDistribution {
    using result_type = UIntType;

private:
    const UIntType point;

public:
    DegenerateDistribution(UIntType point) : point{point} {}

    template <class URBG>
    constexpr result_type operator()(URBG& /* g */)
    {
        return point;
    }
};


template <class... Components>
struct MixtureDistribution {
    static_assert(sizeof...(Components) > 0);
    using result_type = std::common_type_t<typename Components::result_type...>;
    using components_tuple = std::tuple<Components...>;
    using weights = std::array<double, sizeof...(Components)>;

private:
    std::discrete_distribution<size_t> choice;
    components_tuple components;

public:
    MixtureDistribution(const weights& weights, Components&&... components)
        : choice{weights.cbegin(), weights.cend()},
          components{std::forward<Components>(components)...}
    {
    }

    template <class URBG>
    constexpr result_type operator()(URBG& g)
    {
        return invoke_helper(g, choice(g), std::make_index_sequence<sizeof...(Components)>{});
    }

private:
    template <class URBG, size_t... Is>
    constexpr result_type invoke_helper(URBG& g, size_t idx_component, std::integer_sequence<size_t, Is...>)
    {
        result_type res;
        std::initializer_list<int> tmp{(idx_component == Is ? (res = std::get<Is>(components)(g), 0) : 0)...};
        return res;
    }
};


namespace cmdline
{
template <typename T, size_t N>
struct default_reader<std::array<T, N>> {
    std::array<T, N> operator()(const std::string& str)
    {
        std::array<T, N> res;
        size_t idx = 0;
        expandCSV(str, [&](std::string_view str) {
            if (idx >= N) {
                throw cmdline::cmdline_error{""};
            }
            res[idx++] = default_reader<T>{}(std::string{str});
        });
        if (idx != N) {
            throw cmdline::cmdline_error{""};
        }
        return res;
    }
};
namespace detail
{
template <typename T, size_t N>
class lexical_cast_t<std::string, std::array<T, N>, false>
{
public:
    static std::string cast(const std::array<T, N>& array)
    {
        std::ostringstream ostr;
        for (size_t i = 0; i < N; i++) {
            if (i > 0) {
                ostr << ',';
            }
            ostr << lexical_cast<std::string>(array[i]);
        }
        return ostr.str();
    }
};
}  // namespace detail

template <typename T>
struct default_reader<std::optional<T>> {
    std::optional<T> operator()(const std::string& str)
    {
        return default_reader<T>{}(str);
    }
};
namespace detail
{
template <typename T>
class lexical_cast_t<std::string, std::optional<T>, false>
{
public:
    static std::string cast(const std::optional<T>& opt)
    {
        return opt ? lexical_cast<std::string>(*opt) : "(nullopt)";
    }
};
}  // namespace detail
}  // namespace cmdline

struct CMDOpt {
    using RandSeedType = std::random_device::result_type;

    std::string pairs_file_str;
    std::string queries_file_str;
    size_t npairs;
    size_t nqueries;
    operation_t pimtree_op_tag;
    uint64_t scan_width;
    uint64_t zipf_nr_cands;
    bool showinfo;
    bool noinit;

    double zipf_skewness;
    std::optional<uint64_t> zipf_peak;
    int64_t peak_drift_step;
    uint64_t shift_step;
    double shift_rate;
    size_t peak_drift_interval;
    size_t peak_drift_jitter;
    RandSeedType peak_drift_jitter_seed;
    std::array<int64_t, 2> peak_drift_range{};
    std::optional<std::array<int64_t, 2>> amp_range;
    double amp_ratio{};
    bool scramble;
    RandSeedType rand_seed;
    unsigned nthreads;

    CMDOpt(int argc, char* argv[])
    {
        cmdline::parser parser;
        parser.add<std::string>("file_prefix", 'f', "prefix of the output workload file (including directory path)", true);
        parser.add<size_t>("npairs", 'n', "num of generated key-value pairs", false, 100000000);
        parser.add<size_t>("nqueries", 'q', "num of generated operations", false, 20000000);
        parser.add<std::string>("ops", 'o', "kind of generated operations; either of get, insert, delete, pred, scan", true, "", cmdline::oneof<std::string>("get", "insert", "delete", "pred", "scan"));
        parser.add<uint64_t>("scan_width", 'w', "expected num of key-value pairs in each scan", false, 100);
        parser.add<std::string>("zipf_skewness", 'z', "zipfian skewness parameter (often called theta)", false, "0.99");
        parser.add<uint64_t>("zipf_nr_cands", 'c', "size of candidates of the zipfian dist.", false, 2500);
        parser.add<std::optional<uint64_t>>("zipf_peak", 'p', "shift peak of zipf distribution", false);
        parser.add<int64_t>("peak_drift_step", 0, "num of slices the peak of zipf distribution moves at each drift step (0 keeps it at zipf_peak; may be negative)", false, 0);
        parser.add<uint64_t>("shift_step", 0, "num of pairs, in key order, the whole query distribution rotates by at each drift step (0 keeps it fixed; get, pred, and delete only; excludes peak_drift_step)", false, 0);
        parser.add<std::string>("shift_rate", 0, "rotate the whole query distribution, in key order, by floor(this * i) pairs at the i-th query (0 keeps it fixed; get, pred, and delete only; excludes peak_drift_step and shift_step)", false, "0");
        parser.add<size_t>("peak_drift_interval", 0, "num of queries between two drift steps", false, 0);
        parser.add<size_t>("peak_drift_jitter", 0, "draw the num of queries between two drift steps uniformly from peak_drift_interval +/- this (0 keeps it fixed)", false, 0);
        parser.add<std::optional<RandSeedType>>("peak_drift_jitter_seed", 0, "seed for drawing the drift steps' jitter (default: rand_seed)", false);
        parser.add<std::optional<std::array<int64_t, 2>>>("peak_drift_range", 0, "the (inclusive) slice range \"xx,xx\" the drifting peak turns back at (default: the whole slice range)", false);
        parser.add<std::optional<std::array<int64_t, 2>>>("amp_range", 0, "amplify the (inclusive) key range specified as \"xx,xx\"", false);
        parser.add<std::string>("amp_ratio", 0, "amplification ratio (must be positive)", false, "1.0");
        parser.add("scramble", 's', "whether scramble or not");
        parser.add<RandSeedType>("rand_seed", 'r', "seed for random number generator (the default value on the right is chosen randomly each time)", false, std::random_device{}());
        parser.add<unsigned>("num_threads", 't', "num of threads", false, std::numeric_limits<unsigned>::max());
        parser.add("showinfo", 'v', "show debug info if true");
        parser.add("noinit", 0, "do not create init key-value pairs");
        parser.parse_check(argc, argv);

        const std::string file_prefix = parser.get<std::string>("file_prefix");
        npairs = parser.get<size_t>("npairs");
        nqueries = parser.get<size_t>("nqueries");
        const std::string ops = parser.get<std::string>("ops");
        scan_width = parser.get<uint64_t>("scan_width");
        const std::string zipf_skewness_str = parser.get<std::string>("zipf_skewness");
        zipf_nr_cands = parser.get<uint64_t>("zipf_nr_cands");
        zipf_peak = parser.get<std::optional<uint64_t>>("zipf_peak");
        peak_drift_step = parser.get<int64_t>("peak_drift_step");
        shift_step = parser.get<uint64_t>("shift_step");
        const std::string shift_rate_str = parser.get<std::string>("shift_rate");
        shift_rate = std::stod(shift_rate_str);
        peak_drift_interval = parser.get<size_t>("peak_drift_interval");
        peak_drift_jitter = parser.get<size_t>("peak_drift_jitter");
        const auto peak_drift_jitter_seed_opt = parser.get<std::optional<RandSeedType>>("peak_drift_jitter_seed");
        const auto peak_drift_range_opt = parser.get<std::optional<std::array<int64_t, 2>>>("peak_drift_range");
        amp_range = parser.get<std::optional<std::array<int64_t, 2>>>("amp_range");
        const std::string amp_ratio_str = parser.get<std::string>("amp_ratio");
        scramble = parser.exist("scramble");
        rand_seed = parser.get<RandSeedType>("rand_seed");
        peak_drift_jitter_seed = peak_drift_jitter_seed_opt.value_or(rand_seed);
        nthreads = parser.get<unsigned>("num_threads");
        showinfo = parser.exist("showinfo");
        noinit = parser.exist("noinit");

        if (zipf_peak && scramble) {
            std::cerr << "non-zero zipf_peak and scramble options are mutually exclusive" << std::endl;
            throw cmdline::cmdline_error{""};
        }

        if ((peak_drift_step != 0) + (shift_step != 0) + (shift_rate != 0.0) > 1) {
            std::cerr << "peak_drift_step, shift_step, and shift_rate are mutually exclusive" << std::endl;
            throw cmdline::cmdline_error{""};
        }
        if (shift_rate != 0.0) {
            if (shift_rate < 0.0) {
                std::cerr << "shift_rate must not be negative" << std::endl;
                throw cmdline::cmdline_error{""};
            }
            if (ops != "get" && ops != "pred" && ops != "delete") {
                std::cerr << "shift_rate needs get, pred, or delete" << std::endl;
                throw cmdline::cmdline_error{""};
            }
            if (peak_drift_interval != 0 || peak_drift_jitter != 0 || peak_drift_jitter_seed_opt || peak_drift_range_opt) {
                std::cerr << "shift_rate takes no peak_drift_interval, peak_drift_jitter, peak_drift_jitter_seed, or peak_drift_range" << std::endl;
                throw cmdline::cmdline_error{""};
            }
        } else if (shift_step != 0) {
            if (ops != "get" && ops != "pred" && ops != "delete") {
                std::cerr << "shift_step needs get, pred, or delete" << std::endl;
                throw cmdline::cmdline_error{""};
            }
            if (peak_drift_interval == 0) {
                std::cerr << "shift_step needs a non-zero peak_drift_interval" << std::endl;
                throw cmdline::cmdline_error{""};
            }
            if (peak_drift_jitter >= peak_drift_interval) {
                std::cerr << "peak_drift_jitter must be smaller than peak_drift_interval" << std::endl;
                throw cmdline::cmdline_error{""};
            }
            if (peak_drift_range_opt) {
                std::cerr << "peak_drift_range needs peak_drift_step" << std::endl;
                throw cmdline::cmdline_error{""};
            }
        } else if (peak_drift_step == 0) {
            if (peak_drift_interval != 0 || peak_drift_jitter != 0 || peak_drift_jitter_seed_opt || peak_drift_range_opt) {
                std::cerr << "peak_drift_interval, peak_drift_jitter, peak_drift_jitter_seed, and peak_drift_range need a non-zero peak_drift_step or shift_step" << std::endl;
                throw cmdline::cmdline_error{""};
            }
        } else {
            if (!zipf_peak) {
                std::cerr << "peak_drift_step needs zipf_peak, the slice the drift starts at" << std::endl;
                throw cmdline::cmdline_error{""};
            }
            if (peak_drift_interval == 0) {
                std::cerr << "peak_drift_step needs a non-zero peak_drift_interval" << std::endl;
                throw cmdline::cmdline_error{""};
            }
            if (peak_drift_jitter >= peak_drift_interval) {
                std::cerr << "peak_drift_jitter must be smaller than peak_drift_interval" << std::endl;
                throw cmdline::cmdline_error{""};
            }
            peak_drift_range = peak_drift_range_opt.value_or(
                std::array<int64_t, 2>{0, static_cast<int64_t>(zipf_nr_cands) - 1});
            if (peak_drift_range[0] < 0 || peak_drift_range[0] > peak_drift_range[1]
                || peak_drift_range[1] >= static_cast<int64_t>(zipf_nr_cands)) {
                std::cerr << "peak_drift_range is invalid" << std::endl;
                throw cmdline::cmdline_error{""};
            }
            if (static_cast<int64_t>(*zipf_peak) < peak_drift_range[0]
                || static_cast<int64_t>(*zipf_peak) > peak_drift_range[1]) {
                std::cerr << "zipf_peak is outside peak_drift_range" << std::endl;
                throw cmdline::cmdline_error{""};
            }
        }

        if (amp_range) {
            if ((*amp_range)[0] > (*amp_range)[1]) {
                std::cerr << "amp_range is invalid" << std::endl;
                throw cmdline::cmdline_error{""};
            }
            amp_ratio = std::stod(amp_ratio_str);
            if (amp_ratio <= 0.0) {
                std::cerr << "amp_ratio must be positive" << std::endl;
                throw cmdline::cmdline_error{""};
            }
        }

        std::ostringstream ostr_pairs;
        ostr_pairs << file_prefix
                   << "init" << npairs
                   << ".datasorted";
        pairs_file_str = ostr_pairs.str();
        std::ostringstream ostr_queries;
        ostr_queries << file_prefix
                     << ops << nqueries
                     << "_item" << npairs
                     << "_slice" << zipf_nr_cands
                     << (scramble ? "_scramble" : "_ordered")
                     << "_skew" << zipf_skewness_str;
        if (zipf_peak) {
            ostr_queries << "_peak" << *zipf_peak;
        }
        if (peak_drift_step != 0) {
            ostr_queries << "_drift" << peak_drift_step << "x" << peak_drift_interval;
            if (peak_drift_jitter != 0) {
                ostr_queries << "pm" << peak_drift_jitter << "_seed" << peak_drift_jitter_seed;
            }
            ostr_queries << "_in" << peak_drift_range[0] << "_" << peak_drift_range[1];
        }
        if (shift_rate != 0.0) {
            ostr_queries << "_rate" << shift_rate_str;
        }
        if (shift_step != 0) {
            ostr_queries << "_shift" << shift_step << "x" << peak_drift_interval;
            if (peak_drift_jitter != 0) {
                ostr_queries << "pm" << peak_drift_jitter << "_seed" << peak_drift_jitter_seed;
            }
        }
        if (amp_range) {
            ostr_queries << "_amp" << amp_ratio_str << "_in" << (*amp_range)[0] << "_" << (*amp_range)[1];
        }
        ostr_queries << ".data";
        queries_file_str = ostr_queries.str();

        if (ops == "get") {
            pimtree_op_tag = get_t;
        } else if (ops == "insert") {
            pimtree_op_tag = insert_t;
        } else if (ops == "delete") {
            pimtree_op_tag = remove_t;
        } else if (ops == "pred") {
            pimtree_op_tag = predecessor_t;
        } else if (ops == "scan") {
            pimtree_op_tag = scan_t;
        }

        zipf_skewness = std::stod(zipf_skewness_str);

        if (nthreads == std::numeric_limits<unsigned>::max()) {
            nthreads = std::thread::hardware_concurrency() + 1;
        }
        if (nthreads == 0) {
            nthreads = 4;
        }
    }
};


template <typename Func>
void create_slice_dict(const CMDOpt& opt, Func&& func)
{
    if (opt.zipf_peak && opt.peak_drift_step != 0) {
        DriftingDoubleZipfDistribution<size_t> drifting_dist{
            opt.zipf_nr_cands, *opt.zipf_peak, opt.zipf_skewness,
            opt.peak_drift_step, opt.peak_drift_range[0], opt.peak_drift_range[1],
            StepSchedule{opt.peak_drift_interval, opt.peak_drift_jitter, opt.peak_drift_jitter_seed, opt.nqueries}};
        std::forward<Func>(func)(drifting_dist);
    } else if (opt.zipf_peak) {
        DoubleZipfDistribution<size_t> double_zipf_dist{opt.zipf_nr_cands, *opt.zipf_peak, opt.zipf_skewness};
        std::forward<Func>(func)(double_zipf_dist);
    } else {
        ZipfDistribution<size_t> zipf_dist{opt.zipf_nr_cands, opt.zipf_skewness};
        std::forward<Func>(func)(zipf_dist);
    }
}

template <typename Func>
void create_filter(const CMDOpt& opt, Func&& func)
{
    if (opt.amp_range) {
        const int64_t amp_start = (*opt.amp_range)[0], amp_end = (*opt.amp_range)[1];
        const double amp_ratio = opt.amp_ratio;
        std::uniform_real_distribution<double> dist_0_1;
        if (amp_ratio >= 1.0) {
            const double inv_amp_ratio = 1.0 / amp_ratio;
            std::forward<Func>(func)([=](int64_t key, auto& prng) mutable {
                return (amp_start <= key && key <= amp_end) || dist_0_1(prng) < inv_amp_ratio;
            });
        } else {
            std::forward<Func>(func)([=](int64_t key, auto& prng) mutable {
                return (key < amp_start || amp_end < key) || dist_0_1(prng) < amp_ratio;
            });
        }
    } else {
        std::forward<Func>(func)([](int64_t, auto&) { return true; });
    }
}


template <class SliceDist, typename Filter /* bool(int64_t, auto& prng) */>
struct WorkloadGen;
template <class SliceDist, typename Filter>
static WorkloadGen<SliceDist, Filter> instantiate_workload_gen(const CMDOpt& opt, const SliceDist& slice_dist, const Filter& filter = Filter{});

template <class SliceDist, typename Filter>
struct WorkloadGen : ParallelManager<WorkloadGen<SliceDist, Filter>> {
    friend WorkloadGen<SliceDist, Filter> instantiate_workload_gen<SliceDist, Filter>(const CMDOpt& opt, const SliceDist& slice_dist, const Filter& filter);

private:
    explicit WorkloadGen(
        const CMDOpt& opt,
        const SliceDist& slice_dist,
        const Filter& filter,
        std::vector<uint64_t>&& scramble_mapping,
        std::vector<xoshiro256pp>&& rand_gens)
        : ParallelManager<WorkloadGen>(opt.nthreads),
          pairs_file_str{opt.pairs_file_str},
          queries_file_str{opt.queries_file_str},
          npairs{opt.npairs},
          nqueries{opt.nqueries},
          pimtree_op_tag{opt.pimtree_op_tag},
          scan_width{opt.scan_width},
          zipf_nr_cands{opt.zipf_nr_cands},
          shift_step{opt.shift_step % opt.npairs},
          shift_rate{opt.shift_rate},
          shift_schedule{opt.shift_step != 0 ? opt.peak_drift_interval : 1, opt.peak_drift_jitter, opt.peak_drift_jitter_seed, opt.nqueries},
          showinfo{opt.showinfo},
          noinit{opt.noinit},
          slice_dist{slice_dist},
          filter{filter},
          scramble_mapping{std::move(scramble_mapping)},
          rand_gens{std::move(rand_gens)}
    {
    }

    const std::string pairs_file_str;
    const std::string queries_file_str;
    const size_t npairs;
    const size_t nqueries;
    const operation_t pimtree_op_tag;
    const uint64_t scan_width;
    const uint64_t zipf_nr_cands;
    const uint64_t shift_step;
    const double shift_rate;
    const StepSchedule shift_schedule;
    const bool showinfo;
    const bool noinit;

    SliceDist slice_dist;
    Filter filter;
    const std::vector<uint64_t> scramble_mapping;
    std::vector<xoshiro256pp> rand_gens;

    using Clock = std::chrono::system_clock;

    ExtendableBuffer<int64_t> init_keys;
    std::uniform_int_distribution<int64_t> key_dist{std::numeric_limits<int64_t>::min()};
    std::uniform_int_distribution<int64_t> value_dist{VALUE_MIN, VALUE_MAX};
    unsigned merge_step;
    ExtendableBuffer<operation> init_ops;
    std::vector<std::vector<size_t>> counts_per_slice;
    ExtendableBuffer<operation> query_ops;
    std::vector<std::uniform_int_distribution<size_t>> query_item_dists;
    std::vector<std::uniform_int_distribution<int64_t>> query_key_dists;

    using ParallelManager<WorkloadGen<SliceDist, Filter>>::get_parallelism;
    using ParallelManager<WorkloadGen<SliceDist, Filter>>::parallel_run;

public:
    void generate_init_keys_impl(unsigned tid);
    void sort_init_keys_partially(unsigned tid);
    void merge_init_keys(unsigned tid);
    void generate_values_impl(unsigned tid);
    template <operation_t op_tag>
    void generate_queries_impl(unsigned tid);

    void operator()();
};
template <class SliceDist, typename Filter>
void WorkloadGen<SliceDist, Filter>::generate_init_keys_impl(unsigned tid)
{
    auto timer_start = Clock::now();
    const size_t idx_key_begin = npairs * tid / get_parallelism(),
                 idx_key_end = npairs * (tid + 1) / get_parallelism();
    for (size_t idx_key = idx_key_begin; idx_key < idx_key_end; idx_key++) {
        if (tid == 0 && idx_key % 0x10000 == 0) {
            const auto now = Clock::now();
            if (now - timer_start > std::chrono::seconds{3}) {
                std::cout << '[' << pairs_file_str << "] " << (idx_key * 100 / idx_key_end) << "% keys generated" << std::endl;
                timer_start = now;
            }
        }

        init_keys[idx_key] = key_dist(rand_gens[tid]);
    }
}
template <class SliceDist, typename Filter>
void WorkloadGen<SliceDist, Filter>::sort_init_keys_partially(unsigned tid)
{
    const size_t idx_key_begin = npairs * tid / get_parallelism(),
                 idx_key_end = npairs * (tid + 1) / get_parallelism();
    std::sort(&init_keys[idx_key_begin], &init_keys[idx_key_end]);
}
template <class SliceDist, typename Filter>
void WorkloadGen<SliceDist, Filter>::merge_init_keys(unsigned tid)
{
    const unsigned merge_window_size = 2u << merge_step;
    if (tid % merge_window_size == 0) {
        const unsigned tid_prev_window_end = tid + merge_window_size / 2u,
                       tid_window_end = std::min(tid + merge_window_size, get_parallelism());
        if (tid_prev_window_end < tid_window_end) {
            std::inplace_merge(
                &init_keys[npairs * tid / get_parallelism()],
                &init_keys[npairs * tid_prev_window_end / get_parallelism()],
                &init_keys[npairs * tid_window_end / get_parallelism()]);
        }
    }
}
template <class SliceDist, typename Filter>
void WorkloadGen<SliceDist, Filter>::generate_values_impl(unsigned tid)
{
    auto timer_start = Clock::now();
    const size_t idx_pair_begin = npairs * tid / get_parallelism(),
                 idx_pair_end = npairs * (tid + 1) / get_parallelism();
    for (size_t idx_pair = idx_pair_begin; idx_pair < idx_pair_end; idx_pair++) {
        if (tid == 0 && idx_pair % 0x10000 == 0) {
            const auto now = Clock::now();
            if (now - timer_start > std::chrono::seconds{3}) {
                std::cout << '[' << pairs_file_str << "] " << (idx_pair * 100 / idx_pair_end) << "% values generated" << std::endl;
                timer_start = now;
            }
        }

        operation& op = init_ops[idx_pair];
        op.tsk.i = {init_keys[idx_pair], value_dist(rand_gens[tid])};
        op.type = insert_t;
    }
}
template <class SliceDist, typename Filter>
template <operation_t op_tag>
void WorkloadGen<SliceDist, Filter>::generate_queries_impl(const unsigned tid)
{
    auto timer_start = Clock::now();
    const size_t idx_query_begin = nqueries * tid / get_parallelism(),
                 idx_query_end = nqueries * (tid + 1) / get_parallelism();

    if constexpr (op_tag == get_t || op_tag == predecessor_t || op_tag == remove_t) {
        for (size_t idx_query = idx_query_begin; idx_query < idx_query_end; idx_query++) {
            if (tid == 0 && idx_query % 0x10000 == 0) {
                const auto now = Clock::now();
                if (now - timer_start > std::chrono::seconds{3}) {
                    std::cout << '[' << queries_file_str << "] " << (idx_query * 100 / idx_query_end) << "% queries generated" << std::endl;
                    timer_start = now;
                }
            }

            uint64_t idx_slice;
            int64_t key;
            do {
                idx_slice = scramble_mapping[slice_dist(rand_gens[tid], idx_query)];
                const uint64_t shift = shift_rate != 0.0
                                           ? static_cast<uint64_t>(std::floor(shift_rate * static_cast<double>(idx_query))) % npairs
                                           : shift_step * (shift_schedule.step_of(idx_query) % npairs) % npairs;
                const auto tmp = (query_item_dists[idx_slice](rand_gens[tid]) + shift) % npairs;
                if (tmp >= npairs)
                    std::cout << "tmp = " << key << ", npairs = " << npairs << std::endl;
                key = init_keys[tmp];
            } while (!filter(key, rand_gens[tid]));

            if (showinfo) {
                counts_per_slice[tid][idx_slice]++;
            }

            operation& op = query_ops[idx_query];
            switch (op_tag) {
            case get_t: {
                op.tsk.g.key = key;
            } break;
            case predecessor_t: {
                op.tsk.p.key = key;
            } break;
            case remove_t: {
                op.tsk.r.key = key;
            } break;
            default:
                // unreachable
                std::exit(1);
            }
            op.type = op_tag;
        }
    } else {
        const uint64_t scan_range_width = std::numeric_limits<uint64_t>::max() / npairs * scan_width;
        for (size_t idx_query = idx_query_begin; idx_query < idx_query_end; idx_query++) {
            if (tid == 0 && idx_query % 0x10000 == 0) {
                const auto now = Clock::now();
                if (now - timer_start > std::chrono::seconds{3}) {
                    std::cout << '[' << queries_file_str << "] " << (idx_query * 100 / idx_query_end) << "% queries generated" << std::endl;
                    timer_start = now;
                }
            }

            uint64_t idx_slice;
            int64_t key;
            do {
                idx_slice = scramble_mapping[slice_dist(rand_gens[tid], idx_query)];
                key = query_key_dists[idx_slice](rand_gens[tid]);
            } while (!filter(key, rand_gens[tid]));

            if (showinfo) {
                counts_per_slice[tid][idx_slice]++;
            }

            operation& op = query_ops[idx_query];
            switch (op_tag) {
            case scan_t: {
                op.tsk.s.lkey = key;
                op.tsk.s.rkey = std::min(key, std::numeric_limits<int64_t>::max() - static_cast<int64_t>(scan_range_width)) + static_cast<int64_t>(scan_range_width);
            } break;
            case insert_t: {
                op.tsk.i.key = key;
                op.tsk.i.value = value_dist(rand_gens[tid]);
            } break;
            default:
                // unreachable
                std::exit(1);
            }
            op.type = op_tag;
        }
    }
}
template <class SliceDist, typename Filter>
void WorkloadGen<SliceDist, Filter>::operator()()
{
    if (!noinit || pimtree_op_tag == get_t || pimtree_op_tag == predecessor_t || pimtree_op_tag == remove_t) {
        init_keys.reserve(npairs);
        parallel_run(&WorkloadGen::generate_init_keys_impl);
        std::cout << '[' << pairs_file_str << "] 100% keys generated" << std::endl;


        std::cout << '[' << pairs_file_str << "] keys being sorted" << std::endl;
        parallel_run(&WorkloadGen::sort_init_keys_partially);
        for (merge_step = 0; (1u << merge_step) < get_parallelism(); merge_step++) {
            parallel_run(&WorkloadGen::merge_init_keys);
        }
        std::cout << '[' << pairs_file_str << "] 100% keys sorted" << std::endl;


        std::cout << '[' << pairs_file_str << "] resolving duplication" << std::endl;
        {
            std::vector<size_t> dup_idxs;
            std::vector<int64_t> appended_keys;
            for (size_t idx_key = 0; idx_key < npairs - 1; idx_key++) {
                if (init_keys[idx_key] == init_keys[idx_key + 1]) {
                    dup_idxs.push_back(idx_key);

                    int64_t key = key_dist(rand_gens[0]);
                    while (std::binary_search(&init_keys[0], &init_keys[npairs], key)
                           || std::any_of(appended_keys.cbegin(), appended_keys.cend(), [&](int64_t init_key) { return key == init_key; })) {
                        key = key_dist(rand_gens[0]);
                    }
                    appended_keys.push_back(key);
                }
            }

            if (!dup_idxs.empty()) {
                ExtendableBuffer<int64_t> tmp_keys;
                tmp_keys.swap(init_keys);
                init_keys.reserve(npairs);

                std::sort(appended_keys.begin(), appended_keys.end());

                size_t idx_init_key = 0, idx_tmp_key = 0, idx_dup = 0;
                for (const int64_t next_appended : appended_keys) {
                    for (; idx_tmp_key < npairs; idx_tmp_key++) {
                        if (idx_dup < dup_idxs.size() && idx_tmp_key == dup_idxs[idx_dup]) {
                            idx_dup++;
                            continue;
                        }
                        if (tmp_keys[idx_tmp_key] > next_appended) {
                            break;
                        }
                        init_keys[idx_init_key] = tmp_keys[idx_tmp_key];
                        idx_init_key++;
                    }
                    init_keys[idx_init_key] = next_appended;
                    idx_init_key++;
                }
                for (; idx_tmp_key < npairs; idx_tmp_key++) {
                    if (idx_dup < dup_idxs.size() && idx_tmp_key == dup_idxs[idx_dup]) {
                        idx_dup++;
                        continue;
                    }
                    init_keys[idx_init_key] = tmp_keys[idx_tmp_key];
                    idx_init_key++;
                }
            }
        }
        std::cout << '[' << pairs_file_str << "] 100% duplication resolved" << std::endl;
    }


    if (!noinit) {
        std::cout << '[' << pairs_file_str << "] generating values" << std::endl;
        init_ops.reserve(npairs);
        parallel_run(&WorkloadGen::generate_values_impl);
        std::cout << '[' << pairs_file_str << "] 100% values generated" << std::endl;


        std::cout << '[' << pairs_file_str << "] file being written" << std::endl;
        {
            std::ofstream pairs_file{pairs_file_str, std::ios_base::binary};
            if (!pairs_file) {
                std::cerr << "cannot open file " << pairs_file_str << std::endl;
                std::exit(1);
            }
            pairs_file.write(reinterpret_cast<std::ofstream::char_type*>(&init_ops[0]), static_cast<std::streamsize>(sizeof(operation) * npairs));
        }
        std::cout << '[' << pairs_file_str << "] 100% written" << std::endl;
        init_ops.reclaim();
    }


    if (showinfo) {
        counts_per_slice.resize(get_parallelism());
        for (unsigned tid = 0; tid < get_parallelism(); tid++) {
            counts_per_slice[tid].clear();
            counts_per_slice[tid].resize(zipf_nr_cands);
        }
    }

    query_ops.reserve(nqueries);
    if (pimtree_op_tag == get_t || pimtree_op_tag == predecessor_t || pimtree_op_tag == remove_t) {
        query_item_dists.clear();
        query_item_dists.reserve(zipf_nr_cands);
        for (size_t idx_slice = 0; idx_slice < zipf_nr_cands; idx_slice++) {
            query_item_dists.emplace_back(
                /* min */ idx_slice * npairs / zipf_nr_cands,
                /* max */ (idx_slice + 1) * npairs / zipf_nr_cands - 1);
            if (showinfo) {
                std::cout << idx_slice << "th range = [" << query_item_dists.back().min() << ", " << query_item_dists.back().max() << ']' << std::endl;
            }
        }
        switch (pimtree_op_tag) {
        case get_t:
            parallel_run(&WorkloadGen::generate_queries_impl<get_t>);
            break;
        case predecessor_t:
            parallel_run(&WorkloadGen::generate_queries_impl<predecessor_t>);
            break;
        case remove_t:
            parallel_run(&WorkloadGen::generate_queries_impl<remove_t>);
            break;
        default:
            // unreachable
            std::exit(1);
        }

    } else {
        query_key_dists.clear();
        query_key_dists.reserve(zipf_nr_cands);
        const uint64_t avg_slice_width = std::numeric_limits<uint64_t>::max() / zipf_nr_cands,
                       remainder_width = std::numeric_limits<uint64_t>::max() - avg_slice_width * zipf_nr_cands + 1;
        int64_t range_begin = std::numeric_limits<int64_t>::min();
        for (size_t idx_slice = 0; idx_slice < zipf_nr_cands; idx_slice++) {
            if (idx_slice + 1 != zipf_nr_cands) {
                const int64_t range_end = static_cast<int64_t>(static_cast<uint64_t>(std::numeric_limits<int64_t>::min())
                                                               + avg_slice_width * (idx_slice + 1)
                                                               - 1
                                                               + std::min(idx_slice + 1, remainder_width));
                query_key_dists.emplace_back(range_begin, range_end);
                range_begin = range_end + 1;
            } else {
                const int64_t range_end = std::numeric_limits<int64_t>::max();
                query_key_dists.emplace_back(range_begin, range_end);
            }
            if (showinfo) {
                std::cout << idx_slice << "th range = [" << query_key_dists.back().min() << ", " << query_key_dists.back().max() << ']' << std::endl;
            }
        }
        switch (pimtree_op_tag) {
        case scan_t:
            parallel_run(&WorkloadGen::generate_queries_impl<scan_t>);
            break;
        case insert_t:
            parallel_run(&WorkloadGen::generate_queries_impl<insert_t>);
            break;
        default:
            // unreachable
            std::exit(1);
        }
    }
    std::cout << '[' << queries_file_str << "] 100% queries generated" << std::endl;


    std::cout << '[' << queries_file_str << "] file being written" << std::endl;
    {
        std::ofstream queries_file{queries_file_str, std::ios_base::binary};
        if (!queries_file) {
            std::cerr << "cannot open file " << queries_file_str << std::endl;
            std::exit(1);
        }
        queries_file.write(reinterpret_cast<std::ofstream::char_type*>(&query_ops[0]), static_cast<std::streamsize>(sizeof(operation) * nqueries));
    }
    std::cout << '[' << queries_file_str << "] 100% written" << std::endl;
    init_keys.reclaim();
    query_ops.reclaim();


    if (showinfo) {
        for (uint64_t i = 0; i < zipf_nr_cands; i++) {
            const size_t count = std::accumulate(counts_per_slice.cbegin(), counts_per_slice.cend(), size_t{0},
                [i](size_t tmp, auto& vec) { return tmp + vec[i]; });
            std::cout << "num keys in " << i << "th range: " << count << ", " << 100 * static_cast<double>(count) / (double)nqueries << "%" << std::endl;
        }
    }
}


template <class SliceDist, typename Filter>
static WorkloadGen<SliceDist, Filter> instantiate_workload_gen(const CMDOpt& opt, const SliceDist& slice_dist, const Filter& filter)
{
    xoshiro256pp rand_gen{opt.rand_seed};
    std::vector<xoshiro256pp> rand_gens;
    for (unsigned tid = 0; tid < opt.nthreads; tid++) {
        rand_gens.emplace_back(rand_gen);
        rand_gen.jump();
    }

    std::vector<uint64_t> scramble_mapping(opt.zipf_nr_cands);
    std::iota(scramble_mapping.begin(), scramble_mapping.end(), uint64_t{0});
    if (opt.scramble) {
        std::shuffle(scramble_mapping.begin(), scramble_mapping.end(), rand_gen);
    }

    return WorkloadGen{opt, slice_dist, filter, std::move(scramble_mapping), std::move(rand_gens)};
}


int main(int argc, char* argv[])
{
    CMDOpt opt{argc, argv};
    create_slice_dict(opt, [&](auto&& slice_dist) {
        create_filter(opt, [&](auto&& filter) {
            auto workload_gen = instantiate_workload_gen(opt, std::forward<decltype(slice_dist)>(slice_dist), std::forward<decltype(filter)>(filter));
            (workload_gen)();
        });
    });
    return 0;
}
