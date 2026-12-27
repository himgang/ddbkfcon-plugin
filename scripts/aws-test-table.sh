#!/usr/bin/env bash
# Creates, reports on and deletes the disposable AWS test table and its two roles, within DynamoDB's free tier.
# The owner runs this with their own AWS login, for example in AWS CloudShell. See docs/aws-test-setup.md.
set -euo pipefail
export AWS_PAGER=
WCU=20 RCU=1 FREE_UNITS=25 FREE_READS=2500000
TAG=ddbkfcon-disposable-test

fail() { echo "$*" >&2; exit 1; }
[[ $# == 4 && $1 == create || $# == 3 && $1 =~ ^(status|delete)$ ]] ||
  fail 'Usage: aws-test-table.sh create <region> <table> <ARN of the test machine'"'"'s user or role>
       aws-test-table.sh status|delete <region> <table>'
action=$1 region=$2 table=$3
[[ $region =~ ^[a-z]+(-[a-z]+)+-[0-9]$ ]] || fail "Not a region: $region"
[[ $table =~ ^ddbkfcon-test-[a-z0-9-]{1,30}$ ]] || fail 'The table name must be ddbkfcon-test- and then a-z, 0-9 or -'
reader=$table-reader writer=$table-writer config=$table.config machine=${4:-}

aws() { command aws --region "$region" --output text "$@"; }
# Prints nothing if the resource does not exist. Any other failure, such as a missing permission, stops the script,
# but only when called as a plain assignment: inside [[ ]] the shell would ignore it.
find() {
  local out
  if out=$(aws "$@" 2>&1); then echo "$out"; return; fi
  [[ $out == *ResourceNotFoundException* || $out == *NoSuchEntity* ]] || fail "$out"
}
confirm() {
  local typed
  read -r -p "Type the table name to $1: " typed || true
  [[ $typed == "$table" ]] || fail 'Nothing was changed.'
}

account=$(aws sts get-caller-identity --query Account)
echo "Account $account, region $region, table $table"
arn=$(find dynamodb describe-table --table-name "$table" --query Table.TableArn)

create() {
  local role exists
  [[ -z $arn ]] || fail 'The table already exists.'
  # Naming the account itself would let every identity in it use the roles.
  [[ $machine =~ ^arn:aws:iam::$account:(user|role)/[A-Za-z0-9+=,.@_/-]+$ ]] ||
    fail "The test machine's identity must be a user or role ARN of account $account"
  for role in "$reader" "$writer"; do
    exists=$(find iam get-role --role-name "$role" --query Role.RoleName)
    [[ -z $exists ]] || fail "The role $role already exists."
  done
  [[ ! -e $config ]] || fail "$config already exists."
  # The free units are shared by every provisioned table and index in the region.
  local used_w=0 used_r=0 name w r names
  names=$(aws dynamodb list-tables --query 'TableNames[]')
  local units
  for name in $names; do
    [[ $name != None ]] || continue
    units=$(aws dynamodb describe-table --table-name "$name" --query \
      'Table.[[ProvisionedThroughput], GlobalSecondaryIndexes[].ProvisionedThroughput][][].[WriteCapacityUnits, ReadCapacityUnits]')
    while read -r w r; do
      [[ $w =~ ^[0-9]+$ && $r =~ ^[0-9]+$ ]] || continue
      used_w=$((used_w + w)) used_r=$((used_r + r))
    done <<<"$units"
  done
  echo "Already provisioned here: $used_w write and $used_r read units. This adds $WCU and $RCU; $FREE_UNITS of each are free."
  ((used_w + WCU <= FREE_UNITS && used_r + RCU <= FREE_UNITS)) || fail 'That would exceed the free tier. Nothing was changed.'
  echo 'The free tier is shared by all accounts under one payer. Other accounts are not checked.'
  echo "Only $machine will be able to use the two roles."
  confirm 'create it, with two roles that can reach only this table'

  trap 'echo "Creation stopped partway. Run the delete command to remove what exists." >&2' ERR
  aws dynamodb create-table --table-name "$table" --table-class STANDARD \
    --attribute-definitions AttributeName=id,AttributeType=S --key-schema AttributeName=id,KeyType=HASH \
    --billing-mode PROVISIONED --provisioned-throughput "ReadCapacityUnits=$RCU,WriteCapacityUnits=$WCU" \
    --stream-specification StreamEnabled=true,StreamViewType=NEW_AND_OLD_IMAGES \
    --tags "Key=purpose,Value=$TAG" >/dev/null
  aws dynamodb wait table-exists --table-name "$table"
  local stream
  arn=$(aws dynamodb describe-table --table-name "$table" --query Table.TableArn)
  stream=$(aws dynamodb describe-table --table-name "$table" --query Table.LatestStreamArn)
  add_role "$reader" reader "$arn/stream/*" '"dynamodb:DescribeStream","dynamodb:GetShardIterator","dynamodb:GetRecords"'
  add_role "$writer" writer "$arn" '"dynamodb:PutItem","dynamodb:DeleteItem"'
  trap - ERR
  echo "Created. Stream ARN: $stream"
  echo "The profiles for the test machine are in $PWD/$config. They hold no secret."
}

add_role() {
  aws iam create-role --role-name "$1" --tags "Key=purpose,Value=$TAG" --assume-role-policy-document \
    "{\"Version\":\"2012-10-17\",\"Statement\":[{\"Effect\":\"Allow\",\"Principal\":{\"AWS\":\"$machine\"},\"Action\":\"sts:AssumeRole\"}]}" >/dev/null
  aws iam put-role-policy --role-name "$1" --policy-name test-table-only --policy-document \
    "{\"Version\":\"2012-10-17\",\"Statement\":[{\"Effect\":\"Allow\",\"Action\":[$4],\"Resource\":\"$3\"}]}"
  # The plugin has no STS client, so the AWS CLI assumes the role and hands over its temporary credentials. They are
  # renewed every hour. A renewal that fails would fail the connector's task, so it is tried for a while.
  cat >> "$config" <<PROFILES
[profile $2-role]
role_arn = arn:aws:iam::$account:role/$1
source_profile = machine
region = $region

[profile $2]
region = $region
credential_process = sh -c 'for i in 1 2 3 4 5; do aws configure export-credentials --profile $2-role --format process && exit 0; sleep 3; done; exit 1'

PROFILES
}

status() {
  [[ -n $arn ]] || fail 'The table does not exist.'
  aws dynamodb describe-table --table-name "$table" --query \
    'Table.[TableStatus, ProvisionedThroughput.WriteCapacityUnits, ProvisionedThroughput.ReadCapacityUnits, TableSizeBytes, LatestStreamArn]' |
    { read -r state w r size stream; echo "$state, $w write and $r read units, $size bytes, stream $stream"; }
  # A table created again has another stream, so add up the streams. CloudWatch may also publish the same calls
  # without a stream, so take the larger of the two.
  local start end reads=0 streams=0 sum dimensions metrics
  start=$(date -u +%Y-%m-01T00:00:00Z) end=$(date -u +%Y-%m-%dT%H:%M:%SZ)
  metrics=$(aws --output json cloudwatch list-metrics --namespace AWS/DynamoDB --metric-name SuccessfulRequestLatency \
    --dimensions "Name=TableName,Value=$table" Name=Operation,Value=GetRecords --query 'Metrics[].Dimensions')
  while read -r dimensions; do
    [[ $dimensions == \[* ]] || continue
    sum=$(aws cloudwatch get-metric-statistics --namespace AWS/DynamoDB --metric-name SuccessfulRequestLatency \
      --dimensions "$dimensions" --start-time "$start" --end-time "$end" --period 3600 --statistics SampleCount \
      --query 'Datapoints[].[SampleCount]' | awk '{ n += $1 } END { printf "%d", n }')
    if [[ $dimensions == *StreamLabel* ]]; then streams=$((streams + sum)); else reads=$((reads + sum)); fi
  done < <(python3 -c 'import json, sys; [print(json.dumps(d)) for d in json.loads(sys.argv[1]) or []]' "$metrics")
  ((reads >= streams)) || reads=$streams
  echo "Stream reads of this table this month, as CloudWatch reports them so far: $reads of $FREE_READS free"
}

delete() {
  # Only what this script created: the names and the tag must both match.
  local role found=() exists tag
  if [[ -n $arn ]]; then
    tag=$(aws dynamodb list-tags-of-resource --resource-arn "$arn" --query "Tags[?Key=='purpose'].Value")
    [[ $tag == "$TAG" ]] ||
      fail 'This script did not create that table. Nothing was changed.'
  fi
  for role in "$reader" "$writer"; do
    exists=$(find iam get-role --role-name "$role" --query Role.RoleName)
    [[ -n $exists ]] || continue
    tag=$(aws iam list-role-tags --role-name "$role" --query "Tags[?Key=='purpose'].Value")
    [[ $tag == "$TAG" ]] ||
      fail "This script did not create the role $role. Nothing was changed."
    found+=("$role")
  done
  [[ -n $arn || ${#found[@]} -gt 0 ]] || { echo 'Nothing to delete.'; return; }
  echo "To delete: ${arn:-no table}; roles: ${found[*]:-none}"
  confirm 'delete these for good'
  for role in "${found[@]}"; do
    exists=$(find iam get-role-policy --role-name "$role" --policy-name test-table-only --query PolicyName)
    if [[ -n $exists ]]; then
      aws iam delete-role-policy --role-name "$role" --policy-name test-table-only
    fi
    aws iam delete-role --role-name "$role"
  done
  if [[ -n $arn ]]; then
    aws dynamodb delete-table --table-name "$table" >/dev/null
    aws dynamodb wait table-not-exists --table-name "$table"
  fi
  echo "Deleted. Remove the profiles in $config from the test machine."
}

"$action"
