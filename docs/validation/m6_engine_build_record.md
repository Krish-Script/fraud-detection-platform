# M6 engine build record (template and schema)

Status: **TEMPLATE**. This file defines what must be recorded when the C++ engine is built for the Milestone 6
stream-parity run. It contains no measured result. The filled-in record is a JSON file consumed by
`services/ml-service-python/features/stream_parity.py` (`--build-record`), which validates it, embeds it in the
parity ledger entry (`experiments/ledger/parity-<run>.json`), and fails the gate if it does not support the
audited-binary claim.

## Why this exists

Tier-1 bit identity between the engine and mirror M (decision register DEC-4) is a property of a specific audited
binary: MSYS2 UCRT64 GCC 16.2.0, `-O3 -DNDEBUG -std=c++20`, the MSYS2 default target `-march=nocona` (not a
repository setting), and no fused multiply-add. A different compiler, flag set or `-march` is a different
binary and needs its own audit. The parity run therefore starts from a **fresh** build directory,
`services/feature-engine-cpp/build-parity` (ignored by the root `.gitignore`), and records exactly how it was built.

## Fields (JSON, schema `m6-engine-build-record/v1`)

| Field | Requirement checked by the harness |
|---|---|
| `schema` | exactly `m6-engine-build-record/v1` |
| `source_git_commit` | 40 lowercase hex; the commit the engine was built from |
| `source_tree_clean` | `true` (`git status --porcelain` empty at build time) |
| `build_dir_name` | `build-parity` (name only, never a path) |
| `compiler.banner` | first line of `g++ --version`; must contain `MSYS2` and `16.2.0` |
| `compiler.version` | `16.2.0` |
| `cmake.version`, `cmake.generator` | recorded as-is; `cmake.build_type` must be `Release` |
| `flags.cxx_flags` | the effective compile flags; must contain `-O3`, `-DNDEBUG`, `-std=c++20` (or `gnu++20`); must not contain `-ffast-math`, `-Ofast`, `-mfma`, `-mavx2`, `-mavx512f`, `-march=native`, `-mtune=native`, `-ffp-contract=fast`, `-funsafe-math-optimizations`, `-fassociative-math` |
| `flags.default_march` | `nocona` (what `g++ -Q --help=target` reports with no `-march` given) |
| `flags.explicit_march` | `null` (no `-march` flag passed) or `nocona` |
| `fma_scan.tool` / `pattern` / `matches` | `objdump`; the regex used; `matches` must be `0` |
| `fma_scan.scanned_file` / `scanned_file_sha256` | the scanned file name and its SHA-256; must equal `executable.sha256` |
| `ctest.total` / `passed` / `failed` | every test passed (`passed == total >= 1`, `failed == 0`) |
| `executable.name` / `sha256` | `feature_engine_service.exe`; SHA-256 of the file that is run |

No field may contain a host-specific absolute path (`C:\...`, `D:\...`, `/Users/...`, `/home/...`) or a local
user name. The harness rejects a record that does, and refuses to write any tracked JSON that does.

## Template

```json
{
  "schema": "m6-engine-build-record/v1",
  "source_git_commit": "<40 hex>",
  "source_tree_clean": true,
  "build_dir_name": "build-parity",
  "compiler": {"banner": "<first line of g++ --version>", "version": "16.2.0"},
  "cmake": {"version": "<cmake --version>", "generator": "<generator name>", "build_type": "Release"},
  "flags": {"cxx_flags": "<effective flags, from compile_commands.json or the CMake cache>",
            "default_march": "nocona", "explicit_march": null},
  "fma_scan": {"tool": "objdump", "pattern": "vfmadd|vfmsub|vfnmadd|vfnmsub", "scanned_file": "feature_engine_service.exe",
               "scanned_file_sha256": "<64 hex>", "matches": 0},
  "ctest": {"total": 0, "passed": 0, "failed": 0},
  "executable": {"name": "feature_engine_service.exe", "sha256": "<64 hex>"}
}
```

The `0` values in `ctest` are placeholders; a record with `total: 0` is rejected.

## How each value is obtained (to be run only when the build step is authorized)

1. `git rev-parse HEAD` and `git status --porcelain` (must print nothing).
2. `g++ --version` (first line) and `g++ -Q --help=target | findstr /C:"-march="` for the default target.
3. `cmake --version`; generator and build type from the fresh build directory's CMake cache; the effective
   compile flags from `compile_commands.json` (do not paste the path of the compiler or build directory).
4. FMA scan: `objdump -d feature_engine_service.exe`, searched case-insensitively for the pattern above; the match
   count is recorded. Record the SHA-256 of the same file.
5. `ctest` summary line (`N tests passed, M tests failed out of T`).
6. `Get-FileHash -Algorithm SHA256 feature_engine_service.exe`.

## What a passing record does and does not establish

It establishes that the binary that produced the scratch-topic output was built the way the audit assumed. It does
not by itself establish parity; that is the comparator's job (Tier-1 engine == M, bit for bit, on every field and
row), and DEC-3 (tie order of the existing `transaction.events` topic) stays open until its own evidence exists.
