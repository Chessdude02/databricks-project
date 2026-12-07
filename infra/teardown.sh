#!/usr/bin/env bash
# Delete EVERYTHING this project created: the whole resource group, then verify.
# Irreversible: all data in the storage account is deleted.
#
# Usage: bash infra/teardown.sh            (asks you to type the resource group name)
# shellcheck source=infra/_common.sh
source "$(dirname "$0")/_common.sh"

echo "This deletes resource group '$RG' and everything in it (storage, VMs, disks, IPs)."
read -r -p "Type the resource group name to confirm: " answer
if [[ "$answer" != "$RG" ]]; then
  echo "Name did not match. Nothing deleted."
  exit 1
fi

if [[ "$(az group exists --name "$RG")" == "true" ]]; then
  run az group delete --name "$RG" --yes
else
  echo "Resource group '$RG' does not exist (already deleted)."
fi

echo
echo "Verification:"
echo "- group exists: $(az group exists --name "$RG")   (must be false)"
echo "- resource groups left in the subscription:"
az group list --query "[].{name:name, location:location}" -o table
echo "- resources tagged project=nyctlc-spark anywhere in the subscription (must be empty):"
az resource list --tag project=nyctlc-spark --query "[].{name:name, type:type, group:resourceGroup}" -o table
echo "- VMs still present in the subscription (must be empty unless you own others):"
az vm list --query "[].{name:name, group:resourceGroup}" -o table
