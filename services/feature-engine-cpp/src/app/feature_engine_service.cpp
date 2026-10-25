// feature_engine_service: replay `transaction.events` from offset 0, compute features, publish
// `feature.vector`. See include/feature_engine/transport/consumer_loop.hpp.

#include <atomic>
#include <csignal>
#include <cstdlib>
#include <iostream>
#include <stdexcept>
#include <string>
#include <string_view>

#include "feature_engine/pipeline/feature_pipeline.hpp"
#include "feature_engine/reference_data/frequency_table_json.hpp"
#include "feature_engine/transport/consumer_loop.hpp"
#include "feature_engine/transport/feature_codec.hpp"

namespace {

std::atomic<bool> g_stop{false};
extern "C" void onSignal(int) { g_stop.store(true); }

void usage(const char* argv0) {
    std::cerr << "usage: " << argv0
              << " --brokers HOST:PORT --frequency-table FILE.json [--frequency-table-sha256 HEX64]\n"
                 "       [--input-topic T] [--output-topic T] [--group-id G] [--max-dedup-ids N] [--exit-on-eof]\n"
                 "  --frequency-table-sha256: if given, the SHA-256 of the table file's exact bytes must match,\n"
                 "  otherwise the service refuses to start.\n";
}

// 64 hex characters, either case -> lowercase; anything else -> empty string.
std::string normalizeSha256Hex(std::string_view s) {
    if (s.size() != 64) return {};
    std::string out(s);
    for (char& c : out) {
        if (c >= 'A' && c <= 'F') c = static_cast<char>(c - 'A' + 'a');
        else if (!((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f'))) return {};
    }
    return out;
}

}  // namespace

int main(int argc, char** argv) {
    namespace tr = feature_engine::transport;
    tr::ConsumerLoopConfig cfg;
    std::string table_path;
    std::string expected_table_sha256;

    for (int i = 1; i < argc; ++i) {
        const std::string a = argv[i];
        auto next = [&](std::string& dst) {
            if (i + 1 >= argc) return false;
            dst = argv[++i];
            return true;
        };
        std::string v;
        if (a == "--brokers" && next(cfg.brokers)) {
        } else if (a == "--frequency-table" && next(table_path)) {
        } else if (a == "--frequency-table-sha256" && next(v)) {
            expected_table_sha256 = normalizeSha256Hex(v);
            if (expected_table_sha256.empty()) {
                std::cerr << "feature_engine_service: --frequency-table-sha256 must be 64 hex characters\n";
                return 64;
            }
        } else if (a == "--input-topic" && next(cfg.input_topic)) {
        } else if (a == "--output-topic" && next(cfg.output_topic)) {
        } else if (a == "--group-id" && next(cfg.group_id)) {
        } else if (a == "--max-dedup-ids" && next(v)) {
            cfg.max_dedup_ids = static_cast<std::size_t>(std::strtoull(v.c_str(), nullptr, 10));
        } else if (a == "--exit-on-eof") {
            cfg.exit_on_eof = true;
        } else {
            usage(argv[0]);
            return 64;
        }
    }
    if (cfg.brokers.empty() || table_path.empty()) {
        usage(argv[0]);
        return 64;
    }

    std::signal(SIGINT, onSignal);
    std::signal(SIGTERM, onSignal);

    try {
        // The table must have been fit for the feature-contract revision this binary implements.
        const auto loaded = feature_engine::reference_data::loadFrequencyTableJsonFile(
            table_path, feature_engine::transport::kFeatureContractVersion);
        if (!expected_table_sha256.empty() && loaded.sha256_hex != expected_table_sha256) {
            throw std::runtime_error("frequency table '" + table_path + "' has sha256 " + loaded.sha256_hex +
                                     " but --frequency-table-sha256 expects " + expected_table_sha256);
        }
        const auto& table = loaded.table;
        feature_engine::pipeline::FeaturePipeline pipeline(table);
        std::cerr << "feature_engine_service: frequency_table_version=" << table.frequencyTableVersion()
                  << " frequency_table_sha256=" << loaded.sha256_hex
                  << " sha256_pinned=" << (expected_table_sha256.empty() ? "no" : "yes")
                  << " feature_contract_version=" << feature_engine::transport::kFeatureContractVersion
                  << " input=" << cfg.input_topic << " output=" << cfg.output_topic
                  << " replay_from=0 exit_on_eof=" << (cfg.exit_on_eof ? "yes" : "no") << '\n';

        const tr::LoopSummary s = tr::runConsumerLoop(cfg, pipeline, g_stop, std::cerr);

        const auto& c = s.counters;
        std::cerr << "summary: seen=" << c.messages_seen << " produced=" << c.produced
                  << " delivered=" << s.delivered << " skipped=" << c.skippedTotal()
                  << " (decode_failed=" << c.decodeFailedTotal() << " duplicate=" << c.duplicate_transaction_id
                  << " out_of_order=" << c.out_of_order << " redelivered_offset=" << c.redelivered_offset
                  << " pipeline_rejected=" << c.pipeline_rejected << ")"
                  << " reached_end=" << (s.reached_end_of_log ? "yes" : "no") << '\n';
        return 0;
    } catch (const std::exception& e) {
        std::cerr << "feature_engine_service: FATAL: " << e.what() << '\n';
        return 2;
    }
}
