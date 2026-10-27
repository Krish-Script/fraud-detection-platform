#pragma once

// Loader for the frozen frequency-table artifact (feature_contract.md §C), JSON format
// (inter_service_data_contract.md Draft 2 §4.1 item 3 / §5.7). Reading and validating only; fitting
// the table on TRAIN is the offline job's responsibility.
//
// Artifact format, "artifact_schema_version" 1.0.0 (every key required, no others allowed):
//   {
//     "artifact_schema_version": "1.0.0",
//     "feature_contract_version": "1.7",
//     "frequency_table_version": "freq-table-1",
//     "n_train_rows": 295270,
//     "alpha": 1.0,
//     "fields": {
//       "card1": {"k": 13553, "counts": {"9633": 1234, ...}},
//       "card2": {...}, "card3": {...}, "card5": {...}, "addr1": {...}, "addr2": {...}
//     }
//   }
//
// What each invariant comes from (all checked; any violation throws std::runtime_error naming the
// offending key):
//  * Complete vocabulary. feature_contract.md §C: count(v) is the TRAIN occurrence count of v
//    (the per-field missing-value placeholder is an ordinary value); K is the number of distinct
//    levels in TRAIN including the placeholder; every vocabulary entry has count(v) >= 1; a value
//    absent from the table is "unseen" and gets alpha/(N+alpha*K). A pruned table would score a
//    pruned-but-seen value as unseen and silently break Python/C++ parity, so the artifact must
//    list EVERY level. Hence:   k == counts.size()   and   every count >= 1.
//  * Every TRAIN row contributes exactly one value (real or placeholder) to every field, so
//    N = n_train_rows is the same for all six fields and   sum(counts) == n_train_rows.
//  * The formula (count+alpha)/(N+alpha*K) is evaluated in IEEE-754 double on both sides. Counts
//    above 2^53 are not exactly representable, so n_train_rows <= 2^53; and N + alpha*K must be
//    finite for every field. alpha > 0: alpha == 0 is the plain (unsmoothed) rate, which
//    blocker3_frequency_encoding_semantics.md §2.3 rejected, and it would make the unseen floor 0.
//  * Keys of "counts" are canonical decimal int32 strings (no sign except '-', no leading zeros,
//    no "-0"), so two distinct strings are always two distinct integers. Duplicate object keys
//    anywhere in the document are rejected (nlohmann/json alone would keep the last one).
//  * artifact_schema_version is strict MAJOR.MINOR.PATCH. MAJOR must be 1 (incompatible changes
//    bump it). MINOR must be <= kArtifactSchemaMaxMinor: a newer MINOR means an additive field this
//    strict (unknown-key-rejecting) loader cannot know about. PATCH is accepted and ignored.
//  * feature_contract_version must equal the revision the running code implements: the table is
//    "fit once per (TRAIN population, feature-contract version) pair" (§C), and revision 1.8 is what
//    fixed the placeholder literals that appear as keys in "counts".
//  * frequency_table_version is an identifier (it is a join key written into every feature.vector):
//    1..64 chars from [A-Za-z0-9._-], starting with an alphanumeric.
//
// Reserved missing-value placeholders are checked against their owning field: card2=-1,
// card3=-2, card5=-3, addr1=-4, and addr2=-5. A field may omit its placeholder if no TRAIN row
// was missing; card1 has no placeholder and rejects all five reserved keys. Other keys (including
// negative values not reserved above) are not constrained by this loader.
//
// What this loader deliberately does NOT check (it cannot know): that the counts really are the
// TRAIN counts or that non-reserved keys fall in a field's real value range. Those are properties
// of the offline fit and are recorded, with the file's SHA-256, in that experiment's record
// (methodology lock 11).
//
// Binding to frequency_table_version: the label identifies the artifact in the pipeline; the SHA-256
// of the file's exact bytes (LoadedFrequencyTable::sha256_hex) identifies its content. The digest is
// NOT stored inside the file (a file cannot contain its own hash) and is NOT on the wire in V1.
// A label must never be reused for different bytes; the digest recorded next to the label is what
// makes a violation detectable. Treat the file as binary (no CRLF conversion, e.g. -text in
// .gitattributes), or the digest changes.

#include <cstdint>
#include <string>
#include <string_view>

#include "feature_engine/reference_data/frequency_table_provider.hpp"

namespace feature_engine::reference_data {

inline constexpr unsigned kArtifactSchemaMajor = 1;
inline constexpr unsigned kArtifactSchemaMaxMinor = 0;
// Largest N for which every count and N itself are exactly representable as a double.
inline constexpr std::int64_t kMaxExactTrainRows = std::int64_t{1} << 53;

// Throws std::runtime_error with a message naming the offending key.
// `expected_feature_contract_version` is the revision the calling code implements.
FrequencyTableProvider parseFrequencyTableJson(std::string_view json_text,
                                               std::string_view expected_feature_contract_version);

struct LoadedFrequencyTable {
    FrequencyTableProvider table;
    std::string sha256_hex;  // SHA-256 of the file's exact bytes, 64 lowercase hex chars
};

// Reads the file in binary mode, digests the exact bytes, then parses them.
LoadedFrequencyTable loadFrequencyTableJsonFile(const std::string& path,
                                                std::string_view expected_feature_contract_version);

}  // namespace feature_engine::reference_data
