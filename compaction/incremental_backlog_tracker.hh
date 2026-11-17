/*
 * Copyright (C) 2019-present ScyllaDB
 *
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <cmath>

#include "compaction_backlog_manager.hh"
#include "incremental_compaction_strategy.hh"

namespace compaction {

// Backlog for one SSTable run under ICS:
//
//   (1) Bi = Ei * log4 (T / Si),
//
// where Ei is the effective size of the run, Si is the Size of this run, and T is
// the total size of the Table.
//
// To calculate the backlog, we can use the logarithm in any base, but we choose
// 4 as that is the historical minimum for the number of runs being compacted
// together. Although now that minimum could be lifted, this is still a good number
// of runs to aim for in a compaction execution.
//
// T, the total table size, is defined as
//
//   (2) T = Sum(i = 0...N) { Si }.
//
// Ei, the effective size, is defined as
//
//   (3) Ei = Si - Ci,
//
// where Ci is the total amount of bytes already compacted for this run.
// For runs that are not under compaction, Ci = 0 and Si = Ei.
//
// Using the fact that log(a / b) = log(a) - log(b), we rewrite (1) as:
//
//   Bi = Ei log4(T) - Ei log4(Si)
//
// For the entire Table, the Aggregate Backlog (A) is
//
//   A = Sum(i = 0...N) { Ei * log4(T) - Ei * log4(Si) },
//
// which can be expressed as a sum of a table component and a run component:
//
//   A = Sum(i = 0...N) { Ei } * log4(T) - Sum(i = 0...N) { Ei * log4(Si) },
//
// and if we define C = Sum(i = 0...N) { Ci }, then we can write
//
//   A = (T - C) * log4(T) - Sum(i = 0...N) { (Si - Ci)* log4(Si) }.
//
// Because the number of runs can be quite big, we'd like to keep iterations to a minimum.
// We can do that if we rewrite the expression above one more time, yielding:
//
//   (4) A = T * log4(T) - C * log4(T) - (Sum(i = 0...N) { Si * log4(Si) } - Sum(i = 0...N) { Ci * log4(Si) }
//
// When runs are added or removed, we update the static parts of the equation, and
// every time we need to compute the backlog we use the most up-to-date estimate of Ci to
// calculate the compacted parts, having to iterate only over the runs that are compacting,
// instead of all of them. Only runs in a size tier holding at least min_threshold runs
// contribute to the backlog, and the writes in progress are not accounted for.
//
// The runs are taken directly from the sstable set of the compaction group the
// backlog is computed for, rather than being maintained by the tracker on every
// sstable replacement.
class incremental_backlog_tracker final : public compaction_backlog_tracker::impl {
    incremental_compaction_strategy_options _options;

    // Whether the sstables changed since _last_result was calculated. Marked mutable, as
    // the cache is updated on the first backlog() or rates() call after a change.
    mutable bool _backlog_dirty = true;
    // A tier with enough runs to compact: the runs its next compaction reads, their average
    // size, the rate its data was ingested at, from its sstables, and the number of tiers
    // below it, down to the flush tier.
    struct pending_tier {
        size_t runs;
        double run_size;
        utils::rate<utils::units::bytes> ingestion;
        size_t tiers_below;
    };

    // How urgent compaction is, for the log: the runs the eligible tiers hold divided by
    // the runs they would hold at the threshold, times the read discount. 1 when every
    // eligible tier has just reached the threshold and reads pay for it, more the further
    // past the threshold the tiers are, and 1 when no tier is eligible.
    double urgency_factor(double threshold, double read_discount) const;
    // Scales the target down while reads don't pay much for the runs waiting to be
    // compacted: the number of sstables an average point read touches, divided by the
    // threshold, kept between min_read_discount and 1. Reads touching threshold sstables
    // or more get no discount. No reads at all, as in a bulk load, get the most.
    static double read_discount(double threshold, double sstables_per_read);
    // The smallest average run size of the flush tier: bucket_low times the average flush
    // size, as ICS groups runs into tiers.
    static double flush_tier_size(double mean_flush_size, const incremental_compaction_strategy_options& options) {
        return mean_flush_size * options.bucket_low;
    }

    // The shortest period a tier's data is considered ingested over, so data ingested in a
    // burst, or over an unknown period, doesn't ask to be compacted at an arbitrary rate.
    static constexpr std::chrono::minutes min_ingestion_span{10};

    // A tier with more runs than the threshold asks to compact a repayment_refills'th of the
    // excess every refill, so the excess shrinks steadily. Repaying it all in one refill asks
    // for too much: a tier of 16 runs at threshold 4 would ask for four times its inflow.
    // Repaying over more refills lets the excess grow larger before the tier catches up.
    static constexpr double repayment_refills = 2;

    // The lowest read discount. A tier with r runs asks for
    // (1 + (r - threshold) / (repayment_refills * threshold)) times the rate data arrives
    // in it, times the discount, so it stops growing once that product reaches 1. With
    // this floor, that happens at 2 * threshold runs, whatever the threshold.
    static constexpr double min_read_discount = repayment_refills / (repayment_refills + 1);

    // Added to the refill period of every tier, so that a tier refilled within a fraction
    // of a second, e.g. one of tiny runs while tiny sstables are being flushed, asks for no
    // more than the bytes it holds per refill_tax.
    static constexpr std::chrono::seconds refill_tax{1};

    struct inflight_component {
        int64_t total_bytes = 0;
        double contribution = 0;
    };

    inflight_component compacted_backlog(const compaction_backlog_tracker::ongoing_compactions& ongoing_compactions) const;

    struct backlog_calculation_result {
        int64_t total_bytes = 0;
        int64_t total_backlog_bytes = 0;
        float sstables_backlog_contribution = 0.0f;
        std::unordered_set<sstables::run_id> sstable_runs_contributing_backlog;
        // The effective threshold the tiers were found eligible by. It can change while the
        // sstables don't, e.g. with compaction_enforce_min_threshold or once bootstrap ends,
        // so the result is recalculated then too.
        unsigned threshold = 0;
        // The runs eligible for compaction and the tiers they fall into, for the log.
        size_t runs = 0;
        size_t tiers = 0;
        size_t max_runs_in_tier = 0;
        // The tiers with enough runs to compact and the runs their next compactions read:
        // what the target is made of.
        size_t eligible_tiers = 0;
        size_t eligible_runs = 0;
        std::vector<pending_tier> pending_tiers;
        // The average flush size the tiers were placed by, so rates() uses the same flush tier.
        double mean_flush_size = 0;
    };
    // The last calculated backlog contribution of the sstables and the tiers they fall
    // into, recalculated when _backlog_dirty is set.
    mutable backlog_calculation_result _last_result;

    // The number of runs a tier needs for ICS to compact it, as of now.
    static unsigned effective_min_threshold(const compaction_backlog_source& src) noexcept;

    // Recalculates _last_result if the sstables, or the effective threshold, changed since the last time.
    void refresh(const compaction_backlog_source& src) const;

public:
    static double log4(double x) {
        static const double inv_log_4 = 1.0f / std::log(4);
        return log(x) * inv_log_4;
    }

    static backlog_calculation_result calculate_sstables_backlog_contribution(const compaction_backlog_source& src, const incremental_compaction_strategy_options& options);

    incremental_backlog_tracker(incremental_compaction_strategy_options options);

    virtual double backlog(const compaction_backlog_source& src, const compaction_backlog_tracker::ongoing_writes& ow, const compaction_backlog_tracker::ongoing_compactions& oc) const override;
    // The target is the sum, over the tiers with at least min_threshold runs, of what each
    // needs so its compaction ends by the time the tier has min_threshold new runs. See the
    // comment in rates() for how it is computed.
    virtual compaction_rates rates(const compaction_backlog_source& src) const override;

    // The replaced sstables are already reflected in the group's sstable set, so this
    // only invalidates the cached backlog contribution.
    virtual void replace_sstables(const std::vector<sstables::shared_sstable>& old_ssts, const std::vector<sstables::shared_sstable>& new_ssts) override;
};

}
