# Deploying the Salesforce Data Cloud run-events collector

This guide is for the AWS and Salesforce administrators who install the collector in their own
AWS account. It covers what the collector does, what to prepare, how to deploy it with
CloudFormation or Terraform, and how to upgrade, pause, verify and troubleshoot it.

- [What it does](#what-it-does)
- [What gets created](#what-gets-created)
- [Prerequisites](#prerequisites)
- [Create the two secrets](#create-the-two-secrets)
- [Deploy with CloudFormation](#deploy-with-cloudformation)
- [Deploy with Terraform](#deploy-with-terraform)
- [Check that it works](#check-that-it-works)
- [Upgrade to a new version](#upgrade-to-a-new-version)
- [Pause and resume](#pause-and-resume)
- [Verify a release](#verify-a-release)
- [Build your own zip](#build-your-own-zip)
- [Remove it](#remove-it)
- [Salesforce API and event usage](#salesforce-api-and-event-usage)
- [Cost](#cost)
- [Troubleshooting](#troubleshooting)
- [Parameter reference](#parameter-reference)

## What it does

Monte Carlo already lists your Salesforce Data Cloud Data Streams, Data Graphs and Search Indexes
as ETL jobs. The collector adds their **runs**: when each one ran, whether it succeeded, and the
error when it failed, so Monte Carlo can show run history and alert on failures. A Search Index
that refreshes incrementally shows one short run per refresh, with start equal to end when
Salesforce publishes only the final event.

Every minute, AWS starts the collector as a Lambda function. Each run:

1. Reads the Salesforce and Monte Carlo credentials from AWS Secrets Manager.
2. Connects to the Salesforce Pub/Sub API and reads new job status events from three channels:
   `DataStreamStatusEvent`, `MktDataTransformEvent` (Data Graph refreshes) and
   `SearchIndexJobStatusEvent`. It continues from the position saved at the end of the previous
   run.
3. Matches each event to its job and sends the resulting runs to Monte Carlo over HTTPS.
4. Saves its position in S3 once Monte Carlo has accepted the runs, so nothing is skipped and a
   failed run is retried by the next one.

If Monte Carlo refuses or fails a push (unreachable, an error, or a request it rejects as
invalid), the collector keeps the runs and retries them on later runs with an increasing wait,
without moving its position. Nothing is skipped, so a run Monte Carlo keeps rejecting holds back
the runs after it until the cause is fixed; the push-stalled alarm tells you when that happens.

Every 15 minutes (configurable) it also reloads the list of Data Streams, Data Graphs and Search
Indexes from Salesforce, so it knows which job each event belongs to.

The collector only reads from Salesforce. It never changes anything there.

**What it sends to Monte Carlo:** for each run, the job's Salesforce id, the run's start and end
time and status, the error message Salesforce gives for a failed run, and the job type. No records
from your Data Cloud data are read or sent.

**Network:** the function runs outside any VPC and makes outbound HTTPS connections only, to your
Salesforce My Domain, to `api.pubsub.salesforce.com` on port 7443, to the Monte Carlo ingestion
endpoint, and to AWS services in the region (Secrets Manager, S3, CloudWatch Logs).

## What gets created

The CloudFormation template (`deploy/cloudformation/sfdc-run-events.yaml`) and the Terraform module
(`deploy/terraform`) create the same resources:

| Resource | Details |
|---|---|
| Lambda function | Python 3.12, arm64 (or x86_64), 512 MB, 50 s timeout, at most one copy running at a time (reserved concurrency 1), handler `app.handler.handler` |
| EventBridge Scheduler schedule | `rate(1 minute)`, no retries; disabling it pauses the collector |
| S3 bucket for state | Encrypted (SSE-S3), all public access blocked, HTTPS only, versioned (old versions expire after 7 days). Kept when the stack is deleted (CloudFormation); for Terraform, see [Remove it](#remove-it) before running `terraform destroy`. To redeploy without losing the collector's position, pass the kept bucket as `StateBucketName` / `state_bucket_name`. Skipped if you give an existing bucket |
| CloudWatch log group | `/montecarlo/sfdc-run-events`, retention configurable (30 days by default) |
| IAM role for the function | Read the two secrets, read and write objects under the state prefix, list the state bucket (so a missing object reads as "not found"; this lets it see the names, not the contents, of every object in that bucket), write to the log group. Nothing else |
| IAM role for the schedule | Invoke this function only |
| CloudWatch alarms | `<function name>-errors` (the function fails), `<function name>-throttles` (runs couldn't start) and `<function name>-push-stalled` (runs have been waiting to reach Monte Carlo longer than 30 minutes, configurable), optionally notifying an SNS topic |
| CloudWatch Logs metric filter | Turns the waiting time each run reports into the metric the push-stalled alarm watches |
| Policy on your Monte Carlo agent's role (optional) | Only if you pass the agent's role name: read-only access to the collector's log group. See [How Monte Carlo support reads the collector's logs](#how-monte-carlo-support-reads-the-collectors-logs) |

The state prefix holds two small JSON objects, `checkpoint.json` (the position in each event
channel and runs still in progress) and `job_index.json` (the job list).

The stack does **not** create the secrets; you create them first and pass their ARNs.

If you use an existing bucket for state (`StateBucketName` / `state_bucket_name`), the function can
list the names of every object in that whole bucket, though it can only read and write objects under
its own prefix. Prefer the dedicated bucket the stack creates, or a bucket used for nothing else.

## Prerequisites

### Salesforce

1. **An integration user** for the collector. You can reuse the user your Monte Carlo Salesforce
   Data Cloud connection already uses.
2. **A permission set** assigned to that user with:
   - **API Enabled**.
   - **Read** on the platform events `DataStreamStatusEvent`, `MktDataTransformEvent` and
     `SearchIndexJobStatusEvent` (this is what lets the user subscribe to them).
   - Read access to Data Streams, Data Graphs and Search Indexes in Data Cloud (the same access
     Monte Carlo's Data Cloud connection needs to list them).
3. **A connected app (or External Client App) for the OAuth 2.0 JWT Bearer flow:**
   - Enable OAuth, select **Use digital signatures** and upload the certificate of a key pair you
     generate. The private key goes into the Salesforce secret below.
   - OAuth scope: **Manage user data via APIs (`api`)**.
   - Permitted users: **Admin approved users are pre-authorized**, and give the integration user's
     profile or permission set access to the app.
   - Note the **consumer key** (client id).

### Monte Carlo

- A **Monte Carlo ingestion key** (an API key with the Ingestion scope) for your Salesforce Data
  Cloud integration. Your Monte Carlo contact can help you create it.
- The **UUID of the Salesforce Data Cloud integration** in Monte Carlo, shown on the integration's
  page.
- The **ingestion endpoint** for your Monte Carlo instance, if it isn't the default
  `https://integrations.getmontecarlo.com`.

### AWS

- An account and region where you can create the resources above. CloudFormation needs
  `CAPABILITY_IAM`.
- **Unreserved Lambda concurrency:** the function reserves 1 concurrent execution, and AWS
  refuses a reservation that would leave the region's unreserved concurrency below its minimum
  (100 on most accounts). If other functions already reserve most of the quota, or the account
  still has a low starting quota, request a higher Lambda concurrency quota first.
- For CloudFormation: an S3 bucket in the same region to upload the deployment zip to.

## Create the two secrets

Both secrets are JSON. Create them in the same region as the collector.

**Salesforce (JWT Bearer):**

```json
{
  "connect_args": {
    "domain": "yourcompany.my.salesforce.com",
    "client_id": "<consumer key of the connected app>",
    "username": "<integration user's username>",
    "private_key": "<PEM private key, line breaks written as \n>"
  }
}
```

- `domain` is your My Domain host without `https://` (for a sandbox, something like
  `yourcompany--sandboxname.sandbox.my.salesforce.com`).
- `private_key` is the PEM private key whose certificate you uploaded to the connected app, with
  line breaks written as `\n`. Building the JSON with `jq` handles that for you:

```bash
jq -n --arg domain "yourcompany.my.salesforce.com" --arg client_id "<consumer key>" \
  --arg username "<integration user>" --rawfile private_key salesforce-jwt.key \
  '{connect_args: {domain: $domain, client_id: $client_id, username: $username, private_key: $private_key}}' \
  > salesforce-secret.json
aws secretsmanager create-secret --name mc/sfdc-run-events/salesforce \
  --secret-string file://salesforce-secret.json
rm salesforce-secret.json
```

**Monte Carlo ingestion key:**

```json
{
  "mcd_id": "<ingestion key id>",
  "mcd_token": "<ingestion key secret>"
}
```

```bash
aws secretsmanager create-secret --name mc/sfdc-run-events/monte-carlo \
  --secret-string file://monte-carlo-secret.json
rm monte-carlo-secret.json
```

The templates need the **full ARN** of each secret, including the 6-character suffix AWS adds:

```bash
aws secretsmanager describe-secret --secret-id mc/sfdc-run-events/salesforce --query ARN --output text
```

If the secrets are encrypted with a customer managed KMS key instead of the default
`aws/secretsmanager` key, pass that key's ARN too (`SecretsKmsKeyArn` / `secrets_kms_key_arn`).

## Deploy with CloudFormation

Each release on the [Releases page](https://github.com/monte-carlo-data/sfdc-data-cloud-run-events/releases)
has the template (`sfdc-run-events.yaml`) and one zip per architecture. CloudFormation can only
deploy a Lambda zip from an S3 bucket in the same region as the stack, so copy the zip there first.

```bash
VERSION=0.2.0
ARCH=arm64            # or x86_64
BUCKET=<a bucket of yours in the target region>
BASE=https://github.com/monte-carlo-data/sfdc-data-cloud-run-events/releases/download/v$VERSION

curl -fLO "$BASE/sfdc-run-events-$VERSION-$ARCH.zip"
curl -fLO "$BASE/sfdc-run-events-$VERSION-$ARCH.zip.sha256"
curl -fLO "$BASE/sfdc-run-events.yaml"
sha256sum -c "sfdc-run-events-$VERSION-$ARCH.zip.sha256"    # macOS: shasum -a 256 -c ...

aws s3 cp "sfdc-run-events-$VERSION-$ARCH.zip" "s3://$BUCKET/sfdc-run-events-$VERSION-$ARCH.zip"
```

Then create the stack:

```bash
aws cloudformation deploy \
  --stack-name mc-sfdc-run-events \
  --template-file sfdc-run-events.yaml \
  --capabilities CAPABILITY_IAM \
  --parameter-overrides \
    PackageS3Bucket=$BUCKET \
    PackageVersion=$VERSION \
    Architecture=$ARCH \
    SalesforceSecretArn=<salesforce secret ARN> \
    MonteCarloSecretArn=<monte carlo secret ARN> \
    MonteCarloEtlContainerUuid=<integration UUID>
```

For a Salesforce sandbox add `SalesforceLoginUrl=https://test.salesforce.com`. The zip is expected
at `sfdc-run-events-<PackageVersion>-<Architecture>.zip` at the root of the bucket; if you put it
somewhere else, pass its key as `PackageS3Key`. All parameters are listed in the
[parameter reference](#parameter-reference).

**Several Salesforce orgs in one account and region:** deploy one stack per org with a different
`FunctionName` and `StatePrefix`, and set `CreateLogGroup=false` on every stack after the first
(the log group name is fixed, so they share it). Each run's summary line names its function, and each
stack's push-stalled alarm only counts its own function's lines. The log group belongs to the first stack: if you
delete that one, create `/montecarlo/sfdc-run-events` again yourself (or redeploy another stack
with `CreateLogGroup=true`), otherwise the remaining collectors' logs are lost.

## Deploy with Terraform

The module is in `deploy/terraform` of this repository. By default it downloads the release zip
for `package_version` from GitHub and refuses it unless its SHA-256 matches `package_sha256`
(copy the value from the release's `.sha256` file). It uploads the zip to Lambda directly, so no
S3 bucket is needed for the package.

```hcl
provider "aws" {
  region = "us-east-1"
}

module "sfdc_run_events" {
  source = "github.com/monte-carlo-data/sfdc-data-cloud-run-events//deploy/terraform?ref=v0.2.0"

  package_version = "0.2.0"
  architecture    = "arm64"
  package_sha256  = "<contents of sfdc-run-events-0.2.0-arm64.zip.sha256, first field>"

  salesforce_secret_arn          = "<salesforce secret ARN>"
  monte_carlo_secret_arn         = "<monte carlo secret ARN>"
  monte_carlo_etl_container_uuid = "<integration UUID>"
  # salesforce_login_url         = "https://test.salesforce.com"  # for a sandbox
}
```

```bash
terraform init
terraform apply
```

Requirements: Terraform 1.5 or later, AWS provider 6.0 or later, and `bash`, `curl`, `python3` and
`sha256sum` or `shasum` on the machine running Terraform (used to download and check the zip).

**Using a zip you already have** (downloaded separately, or [built yourself](#build-your-own-zip)):
set `package_path` to its local path. Nothing is downloaded then; if you also set
`package_sha256`, the module checks the file against it.

```hcl
  package_path   = "${path.root}/sfdc-run-events-0.2.0-arm64.zip"
  package_sha256 = "<expected SHA-256>"
```

The download happens during `terraform plan`, into the module's folder, and `terraform apply`
reads the file from there. If your pipeline runs plan and apply in different working directories
or machines (a saved plan applied by a later CI job, Terraform Cloud, Atlantis), download and check
the zip in a pipeline step that runs before both and set `package_path` instead.

`package_url` lets you download from another HTTPS location, such as an internal mirror; the
checksum check still applies.

## Check that it works

Within a couple of minutes of deploying:

```bash
aws logs tail /montecarlo/sfdc-run-events --follow
```

You should see one line per run with counts of events read and runs sent, and no errors. Runs
appear in Monte Carlo on each job's page as Data Cloud jobs run. On its first run the collector
reads the event history Salesforce still keeps (about 72 hours) only to find its position: runs
that ended before the deployment are not sent, so Monte Carlo shows runs from the deployment on.

## Upgrade to a new version

Release notes on the [Releases page](https://github.com/monte-carlo-data/sfdc-data-cloud-run-events/releases)
say what changed. Upgrading replaces the function code; the collector continues from its saved
position, so no runs are lost.

**CloudFormation:** download the new zip and template, check the checksum and copy the zip to your
bucket as in [Deploy with CloudFormation](#deploy-with-cloudformation), then:

```bash
aws cloudformation deploy \
  --stack-name mc-sfdc-run-events \
  --template-file sfdc-run-events.yaml \
  --capabilities CAPABILITY_IAM \
  --parameter-overrides PackageVersion=<new version>
```

`deploy` keeps every parameter you don't list at its current value. If you deployed with your own
`PackageS3Key`, pass the new zip's key as well (`PackageS3Key=<new key>`): `PackageVersion` only
builds the default key, so without it the function keeps the old code. Always upload a new version
under a new key (the default file name includes the version): CloudFormation only updates the
function when the key changes.

If you created the stack with `--tags`, pass the same `--tags` on every later `deploy` (upgrades,
pause and resume): a `deploy` without `--tags` removes the stack's tags from its resources.

**Terraform:** change `package_version`, `package_sha256` and the `?ref=` of the module source to
the new release, then `terraform init -upgrade` and `terraform apply`.

Use the template or module and the zip of the same release: the alarms read the log lines of
that version, so mixing releases can leave an alarm that never fires.

**Rolling back** is the same procedure with the previous version.

## Pause and resume

Pausing stops the schedule; nothing runs and nothing is read from Salesforce.

- CloudFormation: `aws cloudformation deploy --stack-name mc-sfdc-run-events --template-file sfdc-run-events.yaml --capabilities CAPABILITY_IAM --parameter-overrides ScheduleState=DISABLED`
- Terraform: set `schedule_enabled = false` and apply.

To resume, set `ScheduleState=ENABLED` / `schedule_enabled = true`. The collector continues from
where it stopped and sends the runs that happened in the meantime, **as long as Salesforce still
has those events**. Salesforce keeps these events for about 72 hours. After a longer pause the
saved position has expired: the collector logs the gap, reads again every event Salesforce still
keeps, and sends those runs; runs from before that are not recovered. A run that had already
finished can then show as in progress again in Monte Carlo until its end event is read again.

**Emergency stop without a deployment:** `aws lambda put-function-concurrency --function-name mc-sfdc-run-events --reserved-concurrent-executions 0`
blocks every invocation immediately (the throttles alarm will fire). To undo it, run the same
command with `--reserved-concurrent-executions 1` (Terraform also restores it on the next
`terraform apply`; a CloudFormation update does not).

## Verify a release

Every release zip has a `.sha256` file next to it, and a build provenance attestation signed by
GitHub Actions.

```bash
sha256sum -c sfdc-run-events-0.2.0-arm64.zip.sha256        # Linux
shasum -a 256 -c sfdc-run-events-0.2.0-arm64.zip.sha256    # macOS

# Proves the zip was built by this repository's release workflow (needs the GitHub CLI):
gh attestation verify sfdc-run-events-0.2.0-arm64.zip --repo monte-carlo-data/sfdc-data-cloud-run-events
```

To check what is deployed, compare the function's code hash with the zip. Lambda reports the
SHA-256 in base64:

```bash
aws lambda get-function-configuration --function-name mc-sfdc-run-events --query CodeSha256 --output text
openssl dgst -sha256 -binary sfdc-run-events-0.2.0-arm64.zip | base64
```

## Build your own zip

You can build the zip from source instead of using the release, for example to review exactly
what runs in your account. You need Python 3.12, `git` and access to PyPI.

```bash
git clone https://github.com/monte-carlo-data/sfdc-data-cloud-run-events.git
cd sfdc-data-cloud-run-events
git checkout v0.2.0
scripts/build.sh            # or: scripts/build.sh arm64
ls dist/                    # sfdc-run-events-0.2.0-arm64.zip, ...-x86_64.zip and their .sha256 files
```

Deploy it like a release zip: copy it to your bucket for CloudFormation, or set `package_path` for
Terraform.

How the build works:

- Dependencies are pinned by exact version and SHA-256 in `requirements.lock` (generated from
  `requirements.txt` by `scripts/lock.sh`) and installed with hash checking, as prebuilt Linux
  wheels for the target architecture. A package whose hash doesn't match stops the build.
- Build-only tools (`grpcio-tools`, used to generate the Pub/Sub API client from
  `proto/pubsub_api.proto`) are not in the zip. `boto3` isn't either: the Lambda runtime provides
  it.
- Code and dependencies are at the root of the zip.

**Reproducibility.** Building the same commit twice gives byte-for-byte the same zip: entries are
sorted, timestamps and file modes are fixed, and nothing machine-specific (such as the path of the
build's Python) is written into it. CI checks this on every change, and builds on Linux (where
releases are built) and macOS have given the same checksums. Your build should therefore match the
release's `.sha256`. If it doesn't, the usual cause is a different compression library (the zlib
Python uses) or a different `pip` (`build.sh` uses the one pinned in `requirements-dev.lock`):
the contents are the same but the bytes are not. To compare contents rather than bytes, unzip both and diff the folders.

## Remove it

**CloudFormation:** `aws cloudformation delete-stack --stack-name mc-sfdc-run-events`. The state
bucket is kept, with its settings, so a new stack can continue from it (`StateBucketName`).

**Terraform:** `terraform destroy` deletes the bucket's settings (public access block, HTTPS-only
policy, versioning, encryption) before it reaches the bucket itself, and then stops at the bucket
if it holds objects. So choose first:

- **Keep the state** to redeploy later: take the bucket and its settings out of Terraform's state,
  then destroy the rest. The bucket keeps all its settings.

  ```bash
  for r in aws_s3_bucket aws_s3_bucket_public_access_block aws_s3_bucket_policy \
           aws_s3_bucket_ownership_controls aws_s3_bucket_versioning \
           aws_s3_bucket_server_side_encryption_configuration aws_s3_bucket_lifecycle_configuration; do
    terraform state rm "module.sfdc_run_events.$r.state[0]"
  done
  terraform destroy
  ```

  Redeploy with `state_bucket_name` set to that bucket.
- **Remove everything:** delete every object version in the bucket (it is versioned, so deleting
  the current objects is not enough), then `terraform destroy`.

## Salesforce API and event usage

Per org, with the default settings:

| What | How much |
|---|---|
| Pub/Sub API subscriptions | 3 channels, connected for a few seconds at the start of each minute's run |
| Events received | One per job status change in Data Cloud (plus a re-delivery if Monte Carlo was unreachable). Events are never replayed from the beginning of the stream |
| REST API calls | 3 list queries every 15 minutes (Data Streams and Data Graphs with SOQL, Search Indexes with the Data Cloud REST API), plus one light call a minute that checks the access token is still accepted before reading (skipped in the minutes that already made a call): about 1,700 calls a day in all. No per-job calls |
| Logins | One OAuth token request when a new function instance starts; the token is reused while the instance stays warm, and replaced as soon as Salesforce stops accepting it |

If Salesforce answers `REQUEST_LIMIT_EXCEEDED`, the collector skips that list refresh and keeps the
previous list. If the Pub/Sub API answers `RESOURCE_EXHAUSTED`, it stops reading for 15 minutes.
Every run logs one `invocation summary` line with its REST calls, logins, events and runs sent;
sum them over a day (for example with CloudWatch Logs Insights) for daily totals.

## Cost

Approximate AWS list prices in us-east-1, per Salesforce org, before any free tier. Check current
pricing for your region.

| | arm64 (default) | x86_64 |
|---|---|---|
| Lambda (43,200 runs a month, about 10-15 s each at 512 MB) | ~$3-4.50 | ~$4-5.50 |
| S3 requests, CloudWatch Logs, Secrets Manager (2 secrets, $0.40 each) | ~$1.50 | ~$1.50 |
| EventBridge Scheduler | within the free tier (14 million invocations a month) | same |
| **Total** | **~$4.50-6 a month** | **~$5.50-7 a month** |

Monte Carlo doesn't charge for the collector itself.

## How Monte Carlo support reads the collector's logs

If you run a Monte Carlo agent on AWS in the **same account and region** as the collector, you
can let it read the collector's logs. Monte Carlo support can then look at them through the agent
while helping you, without asking you for exports. The agent reads `/montecarlo/sfdc-run-events`
in its own account and region only; it can't reach a collector elsewhere.

Pass the name of the agent's execution role (the role of its Lambda function, not the role
Monte Carlo assumes to invoke it):

- CloudFormation: `MonteCarloAgentRoleName=<role name>`. In the agent's stack, it is the physical
  ID of the `ExecutionRole` resource on the Resources tab: the part of the role ARN after `role/`.
- Terraform: `monte_carlo_agent_role_name = module.<your agent module>.mcd_agent_execution_role.name`
  with the Monte Carlo agent module, or the role's name if you created the agent another way.

This adds one inline policy, `<function name>-read-logs`, to that role:

| Actions | Resource |
|---|---|
| `logs:FilterLogEvents`, `logs:StartQuery`, `logs:GetQueryResults`, `logs:Describe*` | The `/montecarlo/sfdc-run-events` log group only |
| `logs:StopQuery` | Every log group in the account and region, because a query is stopped by its id, not its log group. The agent's own stack already grants this |

The agent also has to be told to serve these logs. On the agent's Lambda function, add the
collector's log group name to the `MCD_ALLOWED_LOG_GROUPS` environment variable (a comma-separated
list of exact log group names, empty by default):

```
MCD_ALLOWED_LOG_GROUPS=/montecarlo/sfdc-run-events
```

If it already lists other groups, append this one after a comma. Set it the way you manage the
agent (its CloudFormation stack, its Terraform module, or the Lambda console), so a later agent
update doesn't drop it. The collector's stack prints the name as the `LogGroupName` output
(Terraform: `log_group_name`). The collector never changes the agent's configuration itself.
Without this variable the agent refuses the request with a 403 and the message
`<source> logs are not enabled on this agent: add <log group> to MCD_ALLOWED_LOG_GROUPS`; without
the role policy, reading the group fails with an AWS access denied error.

It gives no write access and nothing outside the log group. The logs hold job names, run statuses,
counts and error messages; the collector never logs credentials. Leave the parameter empty (the default) to
grant nothing. To revoke it, deploy again with the parameter empty; the policy is removed. You can
also remove the group from `MCD_ALLOWED_LOG_GROUPS`.

If the agent runs in another account or region, or you have no agent on AWS, send support the
logs yourself, for example the last 24 hours:

```bash
aws logs filter-log-events --log-group-name /montecarlo/sfdc-run-events \
  --start-time $(( ($(date +%s) - 86400) * 1000 )) --output json > sfdc-run-events-logs.json
```

or the result of a CloudWatch Logs Insights query on the group, such as
`fields @timestamp, level, msg, extra.summary.status | filter ispresent(msg) | sort @timestamp desc | limit 500`.

## Troubleshooting

Start with the logs: `aws logs tail /montecarlo/sfdc-run-events --since 1h`. Each line is JSON
with a `level` and a `msg`.

| Symptom | Likely cause and fix |
|---|---|
| Stack fails: *decreases account's UnreservedConcurrentExecution below its minimum value* | Reserving 1 execution would take the region below the minimum unreserved concurrency the error names. Request a higher Lambda concurrency quota, or lower other functions' reservations |
| Stack fails: *S3 Error Code: NoSuchKey* or *PermanentRedirect* | The zip is not at `s3://PackageS3Bucket/PackageS3Key`, or the bucket is in another region |
| `Runtime.ImportModuleError` mentioning `cygrpc`, `_rust` or `.so` | The zip's architecture doesn't match `Architecture` / `architecture` |
| `invalid_grant` from Salesforce | JWT Bearer setup: user not pre-authorized for the connected app, certificate doesn't match the private key, wrong `username` or `client_id`, or a sandbox without `SalesforceLoginUrl=https://test.salesforce.com` |
| `AccessDeniedException` reading a secret | Wrong ARN, the secret is in another region, or it uses a customer managed KMS key that wasn't passed as `SecretsKmsKeyArn` |
| `AccessDenied` from S3 | With an existing bucket: its policy or default KMS encryption blocks the function. Allow the function's role, or use a bucket created by the stack |
| `401` or `403` from Monte Carlo | The ingestion key in the Monte Carlo secret is wrong, revoked or doesn't have the Ingestion scope |
| Timeouts connecting to Salesforce or Monte Carlo | Outbound HTTPS is blocked; the function needs internet access to the hosts listed in [What it does](#what-it-does) |
| Errors alarm | The function failed in every 5-minute period for 15 minutes. The log line before the error says what failed. Nothing is lost while it fails: each run retries from the saved position |
| Push-stalled alarm | Monte Carlo has refused or failed every push for longer than the threshold. The function keeps running and retrying, so the errors alarm stays quiet. Search the logs for `push_failed`: a `401`/`403` means the ingestion key (see above); `5xx` or timeouts mean Monte Carlo or the network is unavailable and it clears by itself; `Monte Carlo rejected the batch as invalid` names the first and last run of the batch and part of the response, so send that line to Monte Carlo support. Nothing is lost while this lasts, as long as it is resolved within the time Salesforce keeps events |
| Throttles alarm | Invocations couldn't start because the previous one was still running (each waits up to 60 s, then is dropped), or the emergency stop is on. Occasional throttles are harmless; the next run catches up |
| A log line about a gap in a channel | The saved position was older than Salesforce keeps events (about 72 hours; for example after a long pause or outage). The collector re-reads every event Salesforce still keeps; runs older than that are missing in Monte Carlo, and a finished run can show as in progress until its end event is read again |
| `auth.token_rejected_rest` or `auth.token_rejected_pubsub` in the invocation summary | Salesforce stopped accepting the access token before it expired, for example because a session of the same user ended elsewhere. The collector logs in again in the same run and reads normally, so occasional counts are expected. A count in every run means each new token is rejected too: check the integration user's session settings and that no other process revokes its tokens |
| `errors.token_check` in the invocation summary | The token check before reading failed for a reason other than a rejected token (network, timeout, Salesforce error). The run reads with the token it has; repeated counts point to a network or Salesforce problem |
| `errors.event_processing` in the invocation summary | An event couldn't be turned into a run (for example a malformed or unexpected payload). The collector skips that event and goes on with the rest, so that run may be missing or stay in progress in Monte Carlo. The ERROR line `could not build runs from an event; skipping it` names the channel, the event's replay id and the error type (not the event's content); send it to Monte Carlo support. The errors alarm doesn't fire for this, because the invocation still succeeds |
| `errors.unknown_status` in the invocation summary, with a `unknown run status` warning | Salesforce sent a run status this version doesn't know. The run is kept as in progress and the warning names the job and the status; upgrade the collector or tell Monte Carlo support |
| Runs for a new Data Stream don't appear | New jobs are picked up at the next list refresh (15 minutes); events for them are held until then |

## Parameter reference

| CloudFormation | Terraform | Default | Meaning |
|---|---|---|---|
| `PackageS3Bucket` | — | required | Bucket holding the zip (same region) |
| `PackageS3Key` | — | `sfdc-run-events-<version>-<arch>.zip` | Key of the zip |
| `PackageVersion` | `package_version` | pinned release | Release to deploy |
| — | `package_sha256` | required to download | Expected SHA-256 of the zip |
| — | `package_url` | the GitHub release asset | Where to download the zip from |
| — | `package_path` | — | Local zip; skips the download |
| `Architecture` | `architecture` | `arm64` | `arm64` or `x86_64`; must match the zip |
| `SalesforceSecretArn` | `salesforce_secret_arn` | required | Salesforce secret |
| `SalesforceLoginUrl` | `salesforce_login_url` | `https://login.salesforce.com` | `https://test.salesforce.com` for a sandbox |
| `MonteCarloSecretArn` | `monte_carlo_secret_arn` | required | Monte Carlo ingestion key secret |
| `SecretsKmsKeyArn` | `secrets_kms_key_arn` | — | Customer managed KMS key of the secrets |
| `MonteCarloEtlContainerUuid` | `monte_carlo_etl_container_uuid` | required | Salesforce Data Cloud integration in Monte Carlo |
| `MonteCarloIngestEndpoint` | `monte_carlo_ingest_endpoint` | `https://integrations.getmontecarlo.com` | Monte Carlo ingestion endpoint |
| `FunctionName` | `function_name` | `mc-sfdc-run-events` | Function, schedule and alarm names |
| `ScheduleState` | `schedule_enabled` | `ENABLED` / `true` | Pause or resume |
| `JobRefreshSeconds` | `job_refresh_seconds` | `900` | Job list refresh interval (minimum 300) |
| `StateBucketName` | `state_bucket_name` | create one | Existing bucket for state |
| `StatePrefix` | `state_prefix` | `sfdc-run-events/` | Key prefix for state objects |
| `CreateLogGroup` | `create_log_group` | `true` | `false` for a second deployment in the account and region |
| `LogRetentionDays` | `log_retention_days` | `30` | Log retention |
| `PushStalledAlarmSeconds` | `push_stalled_alarm_seconds` | `1800` | How long runs may wait to reach Monte Carlo before the push-stalled alarm fires (minimum 300) |
| `AlarmSnsTopicArn` | `alarm_sns_topic_arn` | — | SNS topic for alarm notifications |
| `MonteCarloAgentRoleName` | `monte_carlo_agent_role_name` | — | Execution role name of a Monte Carlo agent in the same account and region; lets it read the collector's logs |
| — | `tags` | `{}` | Tags for every resource |

The function's environment variables are set from these parameters; see the
[README](../README.md#configuration) for the full list.
