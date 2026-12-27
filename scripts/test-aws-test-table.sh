#!/usr/bin/env bash
# Runs aws-test-table.sh against LocalStack in a container with no network. It never contacts AWS.
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
image=$(sed -n '/^  localstack)/,/;;/s/^ *emulator_image=//p' "$root/scripts/test-connect-eos.sh")
name="aws-test-table-$(cat /proc/sys/kernel/random/uuid)"
trap 'docker rm -f "$name" >/dev/null 2>&1 || true' EXIT
docker run -d --rm --pull never --name "$name" --network none --security-opt no-new-privileges --memory 2g --pids-limit 512 \
  --env SERVICES=dynamodb,dynamodbstreams,iam,sts,cloudwatch --env PROVIDER_OVERRIDE_DYNAMODB=v2 \
  --env PROVIDER_OVERRIDE_DYNAMODBSTREAMS=v2 --env DISABLE_EVENTS=1 --env SKIP_SSL_CERT_DOWNLOAD=1 \
  --mount "type=bind,src=$root/scripts/aws-test-table.sh,dst=/aws-test-table.sh,readonly" "$image" >/dev/null
for _ in $(seq 60); do docker logs "$name" 2>&1 | grep -q '^Ready' && break; sleep 1; done
docker exec -i --env AWS_ENDPOINT_URL=http://127.0.0.1:4566 --env AWS_ACCESS_KEY_ID=fake --env AWS_SECRET_ACCESS_KEY=fake \
  --env AWS_DEFAULT_REGION=us-east-1 "$name" bash -s <<'TEST'
set -euo pipefail
cd "$(mktemp -d)"
T=ddbkfcon-test-one
ME=arn:aws:iam::000000000000:user/machine
aws iam create-user --user-name machine >/dev/null
t() { bash /aws-test-table.sh "$@"; }
# expect <status> <text> <typed answer> <arguments>
expect() {
  local want=$1 text=$2 typed=$3 out got=0; shift 3
  out=$(t "$@" <<<"$typed" 2>&1) || got=$?
  [[ $got == "$want" && $out == *"$text"* ]] || { echo "FAILED: $* gave $got, wanted $want and '$text':"; echo "$out"; exit 1; }
  echo "ok: $1, $text"
}
tables() { aws dynamodb list-tables --query 'join(`,`, TableNames)' --output text; }
table() { aws dynamodb create-table --table-name "$1" --attribute-definitions AttributeName=id,AttributeType=S \
  --key-schema AttributeName=id,KeyType=HASH "${@:2}" >/dev/null; }

expect 1 'must be ddbkfcon-test-' x create us-east-1 orders $ME
expect 1 'Not a region' x create nowhere $T $ME
expect 1 'does not exist' x status us-east-1 $T
expect 0 'Nothing to delete' x delete us-east-1 $T
expect 1 'Nothing was changed' wrong create us-east-1 $T $ME
expect 1 'must be a user or role ARN' $T create us-east-1 $T arn:aws:iam::000000000000:root
expect 1 'must be a user or role ARN' $T create us-east-1 $T arn:aws:iam::111111111111:user/machine
expect 1 Usage $T create us-east-1 $T
[[ $(tables) != *$T* ]]
# Neither the table nor its index alone is over the limit.
aws dynamodb create-table --table-name busy --key-schema AttributeName=id,KeyType=HASH \
  --attribute-definitions AttributeName=id,AttributeType=S AttributeName=g,AttributeType=S \
  --billing-mode PROVISIONED --provisioned-throughput ReadCapacityUnits=1,WriteCapacityUnits=3 --global-secondary-indexes \
  'IndexName=byg,KeySchema=[{AttributeName=g,KeyType=HASH}],Projection={ProjectionType=ALL},ProvisionedThroughput={ReadCapacityUnits=1,WriteCapacityUnits=3}' >/dev/null
expect 1 'Already provisioned here: 6 write and 2 read' $T create us-east-1 $T $ME
expect 1 'exceed the free tier' $T create us-east-1 $T $ME
aws dynamodb delete-table --table-name busy >/dev/null
table orders --billing-mode PROVISIONED --provisioned-throughput ReadCapacityUnits=1,WriteCapacityUnits=2
table ondemand --billing-mode PAY_PER_REQUEST
expect 0 'Already provisioned here: 2 write and 1 read' $T create us-east-1 $T $ME
[[ $(grep -c '^credential_process = ' $T.config) == 2 ]] && ! grep -i secret $T.config
cat $T.config
aws iam get-role --role-name $T-reader --query Role.AssumeRolePolicyDocument.Statement --output json
aws dynamodb describe-table --table-name $T --query 'Table.[ProvisionedThroughput.WriteCapacityUnits,StreamSpecification]' --output json
aws iam get-role-policy --role-name $T-reader --policy-name test-table-only --query PolicyDocument.Statement --output json
aws iam get-role-policy --role-name $T-writer --policy-name test-table-only --query PolicyDocument.Statement --output json
expect 1 'already exists' $T create us-east-1 $T $ME
expect 0 'so far: 0 of 2500000 free' x status us-east-1 $T
# Two streams of this table, and another table's. LocalStack, unlike CloudWatch, also adds these to a query without a
# stream, so that case is not tested.
metric() { aws cloudwatch put-metric-data --namespace AWS/DynamoDB --metric-name SuccessfulRequestLatency --dimensions "$1" \
  --statistic-values "Sum=9,Minimum=1,Maximum=2,SampleCount=$2"; }
metric TableName=$T,Operation=GetRecords,StreamLabel=x 1200
metric TableName=$T,Operation=GetRecords,StreamLabel=y 300
metric TableName=orders,Operation=GetRecords 5000
expect 0 'so far: 1500 of 2500000 free' x status us-east-1 $T
# A lookup that AWS refuses must not count as nothing there.
mkdir denied
printf '#!/bin/sh\ncase "$*" in *"iam get-role "*) echo "An error occurred (AccessDenied)" >&2; exit 254;; esac\nexec %s "$@"\n' \
  "$(command -v aws)" > denied/aws
chmod +x denied/aws
PATH=$PWD/denied:$PATH expect 1 AccessDenied $T delete us-east-1 $T
PATH=$PWD/denied:$PATH expect 1 AccessDenied $T create us-east-1 ddbkfcon-test-two $ME
expect 1 'Nothing was changed' wrong delete us-east-1 $T
[[ $(tables) == *$T* ]]
expect 0 'Deleted' $T delete us-east-1 $T
[[ $(tables) == ondemand,orders && -z $(aws iam list-roles --query "Roles[?contains(RoleName,'$T')].RoleName" --output text) ]]
expect 0 'Nothing to delete' x delete us-east-1 $T
# A table and a role with matching names that the script did not create.
table $T --billing-mode PAY_PER_REQUEST
expect 1 'did not create that table' $T delete us-east-1 $T
aws dynamodb delete-table --table-name $T >/dev/null
aws iam create-role --role-name $T-writer --assume-role-policy-document '{"Version":"2012-10-17","Statement":[]}' >/dev/null
expect 1 'did not create the role' $T delete us-east-1 $T
expect 1 'already exists' $T create us-east-1 $T $ME
[[ $(tables) == ondemand,orders ]]
echo 'PASS: the setup script stayed within its limits and deleted only what it created'
TEST
