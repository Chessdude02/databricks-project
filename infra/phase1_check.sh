#!/usr/bin/env bash
# Phase 1 feasibility check: READ-ONLY. Creates, changes and deletes nothing. Costs $0.
#
# Run on your own computer after `az login`:
#   bash infra/phase1_check.sh eastus eastus2 westus2 centralus > phase1_check.txt
# Then paste phase1_check.txt into the chat. The script does not print subscription or
# tenant IDs or your email; read the file before sharing anyway.
set -uo pipefail

REGIONS=("${@:-eastus}")
SKUS=(Standard_D4as_v5 Standard_D4s_v5 Standard_E4as_v5 Standard_D8as_v5 Standard_F4s_v2)

section() { printf '\n===== %s =====\n' "$1"; }

section "az CLI version"
az version --query '"azure-cli"' -o tsv

section "Subscription (name, state, offer)"
SUB_ID=$(az account show --query id -o tsv)
az account show --query "{name:name, state:state}" -o table
# quotaId names the offer (e.g. AzureForStudents_...); spendingLimit On means services stop
# when credit runs out instead of charging a card.
az rest --method get \
  --url "https://management.azure.com/subscriptions/${SUB_ID}?api-version=2022-12-01" \
  --query "subscriptionPolicies" -o table

section "Policies that limit regions or VM sizes (names and allowed values)"
az policy assignment list \
  --query "[].{policy:displayName, params:parameters}" -o json 2>/dev/null \
  | grep -iE '"policy"|location|sku|listOfAllowed|value' | head -60 \
  || echo "could not list policy assignments"

section "Resource providers (Registered / NotRegistered / not allowed)"
for p in Microsoft.Compute Microsoft.Storage Microsoft.Network Microsoft.Databricks \
         Microsoft.Synapse Microsoft.HDInsight Microsoft.CostManagement Microsoft.Consumption; do
  state=$(az provider show -n "$p" --query registrationState -o tsv 2>&1 | tail -1)
  printf '%-28s %s\n' "$p" "$state"
done

for r in "${REGIONS[@]}"; do
  section "vCPU quota in $r (limit / in use)"
  az vm list-usage --location "$r" \
    --query "[?contains(name.value,'cores') || contains(name.localizedValue,'vCPUs')].{quota:name.localizedValue, used:currentValue, limit:limit}" \
    -o table 2>&1 | grep -iE 'quota|---|Total Regional|DASv5|DSv5|EASv5|FSv2|Low-priority|Spot' \
    || echo "could not read quota for $r"

  section "Public IP quota in $r"
  az network list-usages --location "$r" \
    --query "[?contains(name.value,'PublicIPAddresses')].{quota:name.localizedValue, used:currentValue, limit:limit}" \
    -o table 2>&1 || echo "could not read network quota for $r"

  section "VM sizes offered to this subscription in $r (empty restrictions = OK)"
  for s in "${SKUS[@]}"; do
    az vm list-skus --location "$r" --size "$s" --resource-type virtualMachines \
      --query "[?name=='$s'].{size:name, restrictions:join(',', restrictions[].reasonCode)}" \
      -o tsv 2>&1 | head -1 | sed "s/^$/$s\tNOT OFFERED in $r/"
  done
done

section "Existing resource groups (should be none from this project yet)"
az group list --query "[].{name:name, location:location}" -o table

section "Done"
echo "Also check remaining credit in a browser: https://www.microsoftazuresponsorships.com/Balance"
echo "(or Azure portal > Education > Overview). The CLI cannot read student credit."
