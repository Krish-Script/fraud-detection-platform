#pragma once

// SHA-256 (FIPS 180-4) over a byte string, returned as 64 lowercase hex characters.
//
// Used only to fingerprint the frequency-table artifact file (provenance / pairing check, see
// frequency_table_json.hpp). Not used for anything security-sensitive: the artifact is a trusted
// local file and the digest detects accidents (wrong or altered file), not an attacker.
// Self-contained so the base library needs no crypto dependency; verified against the FIPS/NIST
// known-answer vectors in tests/unit/reference_data/test_frequency_table_json.cpp.

#include <string>
#include <string_view>

namespace feature_engine::reference_data {

std::string sha256Hex(std::string_view bytes);

}  // namespace feature_engine::reference_data
