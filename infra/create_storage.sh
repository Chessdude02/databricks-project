#!/usr/bin/env bash
# Create the resource group, ADLS Gen2 storage account (LRS, hot, hierarchical namespace)
# and the containers. Costs money only for data stored (see docs/01_environment.md):
# about $0.021 per GB per month (Hot LRS, eastus list price, captured 2026-12-07).
#
# Dry run (prints the commands only):   bash infra/create_storage.sh
# Really create (after owner's "yes"):  bash infra/create_storage.sh --yes
# shellcheck source=infra/_common.sh
source "$(dirname "$0")/_common.sh"

CMDS=(
  "az group create --name $RG --location $LOCATION --tags $TAGS"
  "az storage account create --name $STORAGE_ACCOUNT --resource-group $RG --location $LOCATION --sku Standard_LRS --kind StorageV2 --access-tier Hot --enable-hierarchical-namespace true --min-tls-version TLS1_2 --allow-blob-public-access false --tags $TAGS"
)
for c in $CONTAINERS; do
  CMDS+=("az storage fs create --name $c --account-name $STORAGE_ACCOUNT --auth-mode login")
done

if [[ "${1:-}" != "--yes" ]]; then
  echo "DRY RUN. These commands would run:"
  printf '  %s\n' "${CMDS[@]}"
  echo "Re-run with --yes to create them."
  exit 0
fi

for c in "${CMDS[@]}"; do
  # shellcheck disable=SC2086  # word splitting of the stored command is intended
  run $c
done
echo "Created. Note: 'az storage fs create --auth-mode login' needs the role"
echo "'Storage Blob Data Contributor' on the account for your user; if it fails with 403,"
echo "grant it (see docs/01_environment.md) and re-run: existing items are skipped by Azure."
