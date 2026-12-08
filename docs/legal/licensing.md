# Licensing

## Now: Apache-2.0

slice-copy is under the Apache License 2.0.

- LICENSE holds the text of https://www.apache.org/licenses/LICENSE-2.0.txt, unchanged.
- NOTICE holds the copyright line: `Copyright The slice-copy Authors`.
- AUTHORS.md lists the authors.
- Each Python package names the licence in its `pyproject.toml`: `license = "Apache-2.0"`.
- Each package under `packages/` holds copies of LICENSE and NOTICE, and names both in its
  `license-files`. Its wheel and sdist then carry them. `scripts/check-licence-copies.sh` checks
  that the copies match the root files.

A contribution comes in under Apache-2.0, and its contributor keeps the copyright
(CONTRIBUTING.md, "Licence").

## Code from other projects

A file that comes from another project keeps that project's copyright line, and names its licence
in an `SPDX-License-Identifier` header. `scripts/check-commits.sh` comes from Robinauts, under
Apache-2.0.
