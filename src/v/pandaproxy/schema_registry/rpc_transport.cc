/*
 * Copyright 2025 Redpanda Data, Inc.
 *
 * Use of this software is governed by the Business Source License
 * included in the file licenses/BSL.md
 *
 * As of the Change Date specified in that file, in accordance with
 * the Business Source License, use of this software will be governed
 * by the Apache License, Version 2.0
 */

#include "pandaproxy/schema_registry/rpc_transport.h"

#include "kafka/data/rpc/client.h"
#include "kafka/protocol/exceptions.h"
#include "model/fundamental.h"
#include "model/namespace.h"
#include "pandaproxy/schema_registry/exceptions.h"

#include <seastar/core/coroutine.hh>

namespace pandaproxy::schema_registry {

namespace {

/// Throw a structured exception preserving the retriability of the
/// underlying cluster::errc. The service::do_start retry loop uses
/// kafka::is_retriable(e.error) to decide whether to retry after the
/// RPC client's internal retry budget is exhausted, so we map errcs
/// that survive client-level retries (not_leader, timeout) to
/// retriable kafka codes rather than flattening to unknown_server_error.
/// topic_not_exists keeps its legacy pps::exception mapping, consistent
/// with kafka_client_transport's rethrow_partition_error.
[[noreturn]] void
throw_as_kafka_error(std::string_view context, cluster::errc ec) {
    switch (ec) {
    case cluster::errc::topic_not_exists:
        throw exception(
          kafka::error_code::unknown_server_error,
          "_schemas topic does not exist");
    case cluster::errc::not_leader:
        throw kafka::exception(
          kafka::error_code::not_leader_for_partition,
          fmt::format("{}: {}", context, ec));
    case cluster::errc::timeout:
        throw kafka::exception(
          kafka::error_code::request_timed_out,
          fmt::format("{}: {}", context, ec));
    default:
        throw kafka::exception(
          kafka::error_code::unknown_server_error,
          fmt::format("{}: {}", context, ec));
    }
}

} // namespace

rpc_transport::rpc_transport(kafka::data::rpc::client& client)
  : _client(client) {}

ss::future<produce_result> rpc_transport::produce(model::record_batch batch) {
    auto res = co_await _client.produce_with_leader_mitigation(
      model::schema_registry_internal_tp, std::move(batch));
    if (res.ec != cluster::errc::success) {
        throw_as_kafka_error("RPC produce failed", res.ec);
    }
    if (!res.base_offset.has_value()) {
        throw kafka::exception(
          kafka::error_code::unknown_server_error,
          "RPC produce succeeded but base_offset not available");
    }
    co_return produce_result{.base_offset = *res.base_offset};
}

ss::future<model::offset> rpc_transport::get_high_watermark() {
    auto result = co_await _client.get_single_partition_offsets(
      model::schema_registry_internal_tp);
    if (result.has_error()) {
        throw_as_kafka_error(
          "RPC get_partition_offsets failed", result.error());
    }
    co_return kafka::offset_cast(result.value().high_watermark);
}

ss::future<> rpc_transport::consume_range(
  model::offset start,
  model::offset end,
  ss::noncopyable_function<ss::future<ss::stop_iteration>(model::record_batch)>
    consumer) {
    // The RPC consume API may not return all records in a single call,
    // so loop until we've consumed up to the desired end offset.
    // TODO: make configurable?
    constexpr size_t consume_max_bytes = 1 << 20; // 1 MiB per fetch
    constexpr auto consume_timeout = 5s;
    auto current = start;
    while (current < end) {
        auto result = co_await _client.consume(
          model::schema_registry_internal_tp,
          offset_cast(current),
          offset_cast(end),
          1,
          consume_max_bytes,
          consume_timeout);
        if (result.has_error()) {
            throw_as_kafka_error("RPC consume failed", result.error());
        }
        auto& reply = result.value();
        if (reply.err != cluster::errc::success) {
            throw_as_kafka_error("RPC consume error", reply.err);
        }
        if (reply.batches.empty()) {
            // TODO: map to a retriable error_code (e.g. leader_not_available)
            // so service::do_start retries this. kafka_client_transport has
            // the symmetric issue in client_fetch_batch_reader.cc — fix both
            // together.
            throw kafka::exception(
              kafka::error_code::unknown_server_error,
              fmt::format(
                "No records returned in range [{}, {})", current, end));
        }
        for (auto& batch : reply.batches) {
            auto last = batch.last_offset();
            auto stop = co_await consumer(std::move(batch));
            current = model::next_offset(last);
            if (stop == ss::stop_iteration::yes) {
                co_return;
            }
        }
    }
}

ss::future<cluster::errc> rpc_transport::create_topic(
  model::topic_namespace_view tp_ns,
  int32_t partition_count,
  cluster::topic_properties properties,
  int16_t replication_factor) {
    co_return co_await _client.create_topic(
      tp_ns, std::move(properties), partition_count, replication_factor);
}

} // namespace pandaproxy::schema_registry
