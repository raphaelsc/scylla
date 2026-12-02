/*
 * Copyright (C) 2022-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <seastar/util/bool_class.hh>

#include "utils/UUID.hh"

namespace sstables {

using run_id = utils::tagged_uuid<struct run_id_tag>;
using integrity_check = bool_class<class integrity_check_tag>;
using update_sstable_id = bool_class<struct update_sstable_id_tag>;

// What the rates of single-partition reads count, for utils::rate: the point reads,
// and the sstable reads they make, one per sstable a point read reads.
namespace units {
struct point_reads;
struct sstable_reads;
}

} // namespace sstables
