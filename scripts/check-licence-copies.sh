#!/bin/sh
# Each package under packages/ holds copies of the root LICENSE and NOTICE: a package's
# license-files cannot reach outside its own folder, and its wheel and sdist must carry both
# (docs/legal/licensing.md). This script checks that every copy matches the root file.
#
#     scripts/check-licence-copies.sh
set -eu

root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
cd "$root"

failed=0
for package in packages/*/; do
    for file in LICENSE NOTICE; do
        if ! cmp -s "$file" "$package$file"; then
            failed=$((failed + 1))
            printf 'FAIL %s%s differs from the root %s; copy it with cp %s %s\n' \
                "$package" "$file" "$file" "$file" "$package"
        fi
    done
done

if [ "$failed" -ne 0 ]; then
    exit 1
fi
printf 'Every package holds the root LICENSE and NOTICE.\n'
