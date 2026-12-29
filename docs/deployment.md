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
- [Start paused and run once by hand](#start-paused-and-run-once-by-hand)
- [Check that it works](#check-that-it-works)
- [Upgrade to a new version](#upgrade-to-a-new-version)
- [Pause and resume](#pause-and-resume)
- [Verify a release](#verify-a-release)
- [Build your own zip](#build-your-own-zip)
- [Build a container image](#build-a-container-image)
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
4. Saves its position in S3 once Monte Carlo has accepted the runs, so a run that didn't reach
   Monte Carlo is sent again by the next one.

If Monte Carlo refuses or fails a push (unreachable, an error, or a request it rejects as a
whole), the collector keeps the runs and retries them on later runs with an increasing wait,
without moving its position; the push-stalled alarm tells you when that lasts. The one exception is
a run Monte Carlo itself names as invalid because of its own values (for example a status value
Monte Carlo doesn't accept): the collector skips that run, logs an error naming it and the field Monte Carlo rejected, and sends the rest, so one bad run doesn't hold back
the runs after it. See [Runs Monte Carlo rejects](#runs-monte-carlo-rejects).

Every 15 minutes (configurable) it also reloads the list of Data Streams, Data Graphs and Search
Indexes from Salesforce, so it knows which job each event belongs to.

The collector only reads from Salesforce. It never changes anything there.

**What it sends to Monte Carlo:** for each run, the job's Salesforce id, the run's start and end
time and status, the error message Salesforce gives for a failed run, and the job type. No records
from your Data Cloud data are read or sent.

**Network:** the function makes outbound connections only, to your Salesforce My Domain, to
`api.pubsub.salesforce.com` on port 7443, to the Monte Carlo ingestion endpoint, and to Secrets
Manager and S3 in the region. Nothing connects to it. By default it runs outside any VPC; to run it
in one of your VPCs, see [Run it in a VPC](#run-it-in-a-vpc).

## What gets created

The CloudFormation template (`deploy/cloudformation/sfdc-run-events.yaml`) and the Terraform module
(`deploy/terraform`) create the same resources:

| Resource | Details |
|---|---|
| Lambda function | Python 3.12, arm64 (or x86_64), 512 MB, 50 s timeout, at most one copy running at a time (reserved concurrency 1), handler `app.handler.handler` |
| EventBridge Scheduler schedule | `rate(1 minute)`, no retries; disabling it pauses the collector |
| S3 bucket for state | Encrypted (SSE-S3), all public access blocked, HTTPS only, versioned (old versions expire after 7 days). Kept when the stack is deleted (CloudFormation); for Terraform, see [Remove it](#remove-it) before running `terraform destroy`. To redeploy without losing the collector's position, pass the kept bucket as `StateBucketName` / `state_bucket_name`. Skipped if you give an existing bucket |
| CloudWatch log group | `/montecarlo/sfdc-run-events`, retention configurable (30 days by default) |
| IAM role for the function | Read the two secrets, read and write objects under the state prefix, list the state bucket (so a missing object reads as "not found"; this lets it see the names, not the contents, of every object in that bucket), write to the log group. In a VPC (or while `KeepVpcPermissions` / `keep_vpc_permissions` is true), also create and delete the function's network interfaces. Nothing else |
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

   With these permissions, the user must be able to make the calls below. They are the only calls
   the collector makes to Salesforce:

   | Call | Used for |
   |---|---|
   | SOQL `SELECT Id, ExternalRecordIdentifier FROM DataStream` | The Data Stream list |
   | SOQL `SELECT Id, DataGraphApiName FROM DataGraph` | The Data Graph list |
   | REST `GET /services/data/v62.0/ssot/search-index` | The Search Index list |
   | REST `GET /services/data/v62.0/` | The check that the access token is still accepted, made only after a few minutes without events (see [The access token check](#the-access-token-check)) |
   | Pub/Sub API `Subscribe` to `/event/DataStreamStatusEvent`, `/event/MktDataTransformEvent` and `/event/SearchIndexJobStatusEvent` | The job status events |

   The quickest way to check the permissions is to [run the collector once by hand](#start-paused-and-run-once-by-hand)
   before you start its schedule. A missing list permission shows as a `job list refresh failed`
   error that names the job type. A missing event permission shows as `"status": "read_error"` in
   the run's `invocation summary` line, with the channel and Salesforce's error under
   `read_errors`.
3. **A connected app (or External Client App)** for the integration user to log in with. The
   collector supports two OAuth 2.0 flows. The rest of this guide uses JWT Bearer:
   - **JWT Bearer:** enable the JWT Bearer flow, select **Use digital signatures** and upload the
     certificate of a key pair you generate. The private key goes into the Salesforce secret
     below. Set **Permitted users** to **Admin approved users are pre-authorized**, and give the
     integration user's profile or permission set access to the app.
   - **Client credentials:** enable the client credentials flow and set the integration user as
     the app's run-as (execution) user. Note the **consumer secret** too. The access token
     belongs to that user, so the permission set above goes to that user.
   - OAuth scopes: **Manage user data via APIs (`api`)** and **Perform requests at any time
     (`refresh_token`, `offline_access`)**. Salesforce doesn't issue JWT Bearer tokens without
     the second scope, even though the collector never uses a refresh token.
   - Note the **consumer key** (client id).

### Monte Carlo

- A **Salesforce Data Cloud connection with ETL job collection enabled**, on one connection per
  Salesforce org. The collector adds runs to the jobs Monte Carlo already lists for that
  connection.
- A **Monte Carlo ingestion key** (an API key with the Ingestion scope). Your Monte Carlo contact
  can help you create it. If the key is limited to specific resources, the ETL container's UUID
  (below) must be one of them: Monte Carlo refuses a push for any other resource with HTTP 403,
  `Resource not authorized for this integration key`. A key limited to the integration's UUID
  alone is refused.
- The **UUID of the connection's ETL container** in Monte Carlo: the Salesforce Data Cloud ETL
  container Monte Carlo creates when you enable ETL job collection on the connection. See
  [Find the ETL container UUID](#find-the-etl-container-uuid). It is **not** the UUID shown on the
  integration's page in Monte Carlo.
- The **ingestion endpoint** for your Monte Carlo instance, if it isn't the default
  `https://integrations.getmontecarlo.com`.

#### Find the ETL container UUID

The collector sends every run with this UUID (`MonteCarloEtlContainerUuid` /
`monte_carlo_etl_container_uuid`), and Monte Carlo files the runs under the ETL container it names.
The UUID shown on the integration's page (its **Resource ID**) is the integration's own UUID, a
different identifier. **With a wrong UUID, Monte Carlo accepts every push but ignores the runs**
(unless the ingestion key is limited to other resources, which gives a 403 instead): the collector
logs no error, the push-stalled alarm stays quiet, and no runs ever appear in Monte Carlo.

The Monte Carlo UI doesn't show the ETL container UUID. Get it from the Monte Carlo API with the
`getEtlContainers` query. It needs a Monte Carlo **API key** (not the ingestion key, which the API
refuses with HTTP 403) whose permissions include access to integration settings. The commands
below use the default API endpoint, `https://api.getmontecarlo.com/graphql`; if your Monte Carlo instance has its own, use that
(for `pycarlo`, set `MCD_API_ENDPOINT`).

```bash
curl -s https://api.getmontecarlo.com/graphql \
  -H "x-mcd-id: <API key id>" -H "x-mcd-token: <API key secret>" \
  -H "Content-Type: application/json" \
  -d '{"query": "query { getEtlContainers { uuid name type connections { uuid warehouse { uuid name } } } }"}' \
  | jq '.data.getEtlContainers[] | select(.type == "SALESFORCE_DATA_CLOUD")'
```

Or with the Monte Carlo Python SDK (`pip install pycarlo`), which reads the API key from the
`MCD_DEFAULT_API_ID` and `MCD_DEFAULT_API_TOKEN` environment variables or from
`~/.mcd/profiles.ini`:

```python
from pycarlo.core import Client

QUERY = """
query {
  getEtlContainers {
    uuid
    name
    type
    connections { uuid warehouse { uuid name } }
  }
}
"""

for container in Client()(QUERY).get_etl_containers:
    if container.type == "SALESFORCE_DATA_CLOUD":
        for connection in container.connections:
            print(
                container.uuid, container.name, "| integration:", connection.warehouse.name, connection.warehouse.uuid
            )
```

Take the `uuid` of the container whose `type` is `SALESFORCE_DATA_CLOUD`. Monte Carlo creates one
such container for each Salesforce Data Cloud connection on which ETL job collection is enabled, and
`connections[].uuid` is that connection. If you see none, ETL job collection isn't enabled yet.

If you see several, pick the one for this Salesforce org's connection:

- `connections[].warehouse` is the integration the connection belongs to (`name`, and `uuid` as
  shown on the integration's page). It narrows the list to one org, but an integration can have
  several connections, so it may not be enough on its own.
- The container's default `name` is `Salesforce Data Cloud (<dataspace, or else the domain>,
  <first 8 characters of the connection's UUID>)`, which tells connections apart.

Enable ETL job collection on **one** Salesforce Data Cloud connection per Salesforce org, and deploy
one collector per org with that connection's container UUID. Each container holds its own copy of
the org's jobs, and runs only reach the jobs of the container the collector names. If ETL job
collection is enabled on more than one connection of the same org, only the jobs under the
configured container get runs and run-failure alerts.

### AWS

- An account and region where you can create the resources above. CloudFormation needs
  `CAPABILITY_IAM`.
- **Unreserved Lambda concurrency:** the function reserves 1 concurrent execution, and AWS
  refuses a reservation that would leave the region's unreserved concurrency below its minimum
  (100 on most accounts). If other functions already reserve most of the quota, or the account
  still has a low starting quota, request a higher Lambda concurrency quota first.
- For CloudFormation: an S3 bucket in the same region to upload the deployment zip to.
- **Permissions for whoever deploys** (the user or role that runs CloudFormation or Terraform).
  It creates, updates, tags and deletes the resources in [What gets created](#what-gets-created),
  so it needs:

  | Service | What for |
  |---|---|
  | CloudFormation | Create and update the stack through change sets (`aws cloudformation deploy`), with `CAPABILITY_IAM`. Not needed for Terraform |
  | IAM | Create, tag and delete the two roles and their inline policies; `iam:PassRole` on both roles (to Lambda and to EventBridge Scheduler). With `MonteCarloAgentRoleName`, also `iam:PutRolePolicy`, `iam:GetRolePolicy` and `iam:DeleteRolePolicy` on the agent's role |
  | Lambda | Create, update, tag and delete the function, including `lambda:PutFunctionConcurrency` / `lambda:DeleteFunctionConcurrency` and `lambda:PutFunctionEventInvokeConfig` / `lambda:DeleteFunctionEventInvokeConfig` |
  | EC2 | Only to [run it in a VPC](#run-it-in-a-vpc): `ec2:DescribeSubnets`, `ec2:DescribeSecurityGroups`, `ec2:DescribeVpcs` and `ec2:GetSecurityGroupsForVpc`, which Lambda checks when the function is given subnets, and `ec2:DescribeNetworkInterfaces`, which lets CloudFormation wait for the function's network interfaces to be deleted when you delete the stack, and lets you list them when you [leave the VPC](#leave-the-vpc). To [delete interfaces left behind](#delete-interfaces-left-behind), also `ec2:DeleteNetworkInterface` |
  | EventBridge Scheduler | Create, update, tag and delete the schedule |
  | S3 | Create the state bucket and set its encryption, versioning, lifecycle, ownership controls, public access block and bucket policy (not needed with an existing bucket). For CloudFormation, also `s3:GetObject` on the uploaded zip |
  | CloudWatch Logs | Create the log group, set its retention, create the metric filter |
  | CloudWatch | Create and delete the three alarms |
  | Secrets Manager | Only to create the two secrets and read their ARNs ([Create the two secrets](#create-the-two-secrets)). The deployment itself doesn't read them |

  Terraform also reads every resource it manages on each plan, and calls `sts:GetCallerIdentity`.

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

**Salesforce (client credentials),** instead of the above if your app uses the client credentials
flow: replace `username` and `private_key` with the app's consumer secret.
`SalesforceLoginUrl` / `salesforce_login_url` is not used with this flow.

```json
{
  "connect_args": {
    "domain": "yourcompany.my.salesforce.com",
    "client_id": "<consumer key of the app>",
    "client_secret": "<consumer secret of the app>"
  }
}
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

The template has the same file name in every release. Keep each version in a folder of its own, as
below, so a later download doesn't overwrite the template you need to
[roll back](#roll-back-to-a-previous-version) or [pause](#pause-and-resume). Run this from the
folder that holds them all, not from inside another version's folder:

```bash
VERSION=<version>     # the release to deploy, without the v (the tag v1.2.3 is version 1.2.3)
ARCH=arm64            # or x86_64
BUCKET=<a bucket of yours in the target region>
BASE=https://github.com/monte-carlo-data/sfdc-data-cloud-run-events/releases/download/v$VERSION

mkdir -p "sfdc-run-events-$VERSION" && cd "sfdc-run-events-$VERSION"
curl -fLO "$BASE/sfdc-run-events-$VERSION-$ARCH.zip"
curl -fLO "$BASE/sfdc-run-events-$VERSION-$ARCH.zip.sha256"
curl -fLO "$BASE/sfdc-run-events.yaml"
curl -fLO "$BASE/sfdc-run-events.yaml.sha256"               # 0.4.1 and later
sha256sum -c "sfdc-run-events-$VERSION-$ARCH.zip.sha256"    # macOS: shasum -a 256 -c ...
sha256sum -c sfdc-run-events.yaml.sha256                    # 0.4.1 and later
```

Go on only if each check prints `OK`. For 0.4.0 and earlier only the zip's check applies: the
template has no `.sha256` file, so its download and its check fail. To also check that this
repository's release workflow built the files, run the `gh attestation verify` commands in
[Verify a release](#verify-a-release). Then copy the zip to your bucket:

```bash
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
    MonteCarloEtlContainerUuid=<etl-container-uuid>
```

`<etl-container-uuid>` is the UUID from [Find the ETL container UUID](#find-the-etl-container-uuid),
not the UUID shown on the integration's page. To check the credentials before the schedule starts,
add `ScheduleState=DISABLED` and see [Start paused and run once by hand](#start-paused-and-run-once-by-hand).

For a Salesforce sandbox add `SalesforceLoginUrl=https://test.salesforce.com`. The zip is expected
at `sfdc-run-events-<PackageVersion>-<Architecture>.zip` at the root of the bucket; if you put it
somewhere else, pass its key as `PackageS3Key`. The template attached to a release defaults
`PackageVersion` to that release; the template in the repository has no default, so with it you
must pass `PackageVersion`. All parameters are listed in the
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
  source = "github.com/monte-carlo-data/sfdc-data-cloud-run-events//deploy/terraform?ref=v<version>"

  package_version = "<version>" # required: the same release as ?ref=, without the v
  architecture    = "arm64"
  package_sha256  = "<contents of sfdc-run-events-<version>-arm64.zip.sha256, first field>"

  salesforce_secret_arn          = "<salesforce secret ARN>"
  monte_carlo_secret_arn         = "<monte carlo secret ARN>"
  monte_carlo_etl_container_uuid = "<etl-container-uuid>" # see "Find the ETL container UUID"
  # salesforce_login_url         = "https://test.salesforce.com"  # for a sandbox
  # schedule_enabled             = false  # to run it once by hand before the schedule starts
  # subnet_ids                   = ["subnet-...", "subnet-..."]  # to run it in a VPC, see "Run it in a VPC"
  # security_group_ids           = ["sg-..."]
}
```

```bash
terraform init
terraform apply
```

`package_version` is required and has no default: set it to the release in the module's `?ref=`,
so the module and the zip are the same release, and an upgrade is always a change you make. The
module of 0.4.0 and earlier defaulted it to its own release; with a later module, a configuration
that doesn't set it fails at `terraform plan` with `Missing required argument`.

Requirements: Terraform 1.5 or later, AWS provider 6.0 or later, and `bash`, `curl`, `python3` and
`sha256sum` or `shasum` on the machine running Terraform (used to download and check the zip).

**Using a zip you already have** (downloaded separately, or [built yourself](#build-your-own-zip)):
set `package_path` to its local path. Nothing is downloaded then; if you also set
`package_sha256`, the module checks the file against it.

```hcl
  package_path   = "${path.root}/sfdc-run-events-<version>-arm64.zip"
  package_sha256 = "<expected SHA-256>"
```

The module checks the zip's SHA-256, not its attestation. To check that too, download the zip,
verify it as in [Verify a release](#verify-a-release), and set `package_path` to it.

The download happens during `terraform plan`, into the module's folder, and `terraform apply`
reads the file from there. If your pipeline runs plan and apply in different working directories
or machines (a saved plan applied by a later CI job, Terraform Cloud, Atlantis), download and check
the zip in a pipeline step that runs before both and set `package_path` instead.

`package_url` lets you download from another HTTPS location, such as an internal mirror; the
checksum check still applies.

## Run it in a VPC

The VPC option is in the template and the module of 0.4.0 and later. The template and the module of
0.3.1 and earlier don't have these inputs, and run the function outside any VPC.
`KeepVpcPermissions` / `keep_vpc_permissions`, used to [leave the VPC](#leave-the-vpc), came after
0.4.1.

If your AWS policy requires Lambda functions to run in a VPC, give the function subnets and
security groups: `SubnetIds` and `SecurityGroupIds` (comma-separated, no spaces) with
CloudFormation, `subnet_ids` and `security_group_ids` with Terraform. Set both or neither: one
without the other is refused. The function's role then also gets the EC2 permissions Lambda needs
to create and delete the function's
network interfaces in those subnets (the same actions as the AWS managed policy
`AWSLambdaVPCAccessExecutionRole`), and a statement that denies those actions to the function's own
code, so only Lambda can use them.

```bash
aws cloudformation deploy ... --parameter-overrides ... \
    SubnetIds=subnet-0123456789abcdef0,subnet-0fedcba9876543210 \
    SecurityGroupIds=sg-0123456789abcdef0
```

A function in a VPC gets no public IP address, so the VPC must give these subnets outbound access:

| Destination | Port | How |
|---|---|---|
| Your Salesforce My Domain (`<my-domain>.my.salesforce.com`; logins and REST calls) | 443 | NAT gateway (or another route to the internet) |
| `api.pubsub.salesforce.com` (Pub/Sub API, gRPC) | 7443 | NAT gateway |
| The Monte Carlo ingestion endpoint (`MonteCarloIngestEndpoint` / `monte_carlo_ingest_endpoint`) | 443 | NAT gateway |
| Secrets Manager in the region | 443 | NAT gateway, or an interface VPC endpoint with private DNS |
| S3 in the region (the state bucket) | 443 | NAT gateway, or a gateway VPC endpoint on the subnets' route table |

Salesforce and Monte Carlo are reached over the internet, so the subnets need a NAT gateway or
another route to the internet even with VPC endpoints. The table has no row for CloudWatch Logs:
Lambda delivers the function's logs itself, outside your VPC, so they need no route.

- **Subnets:** private subnets whose route table sends `0.0.0.0/0` to a NAT gateway. A public
  subnet with only an internet gateway doesn't work: the function has no public IP there. Pick
  subnets in at least two Availability Zones, so the function keeps running if one zone has a
  problem.
- **Security groups:** no inbound rules are needed. Outbound, allow TCP 443 and 7443 to
  `0.0.0.0/0` (Salesforce's and Monte Carlo's addresses change), or keep the default "all outbound".
  If the VPC uses your own DNS servers instead of the Amazon-provided one, also allow UDP and TCP 53
  to them. With VPC endpoints, their security group must accept 443 from the function's group.
- **DNS:** the VPC needs DNS resolution (`enableDnsSupport`), and `enableDnsHostnames` too for a
  Secrets Manager endpoint with private DNS.
- **Fixed outbound address:** everything leaves through the NAT gateway's Elastic IP. If your
  Salesforce org restricts logins by IP address, allow that address for the integration user.
- **Network cost:** a new NAT gateway is charged by the hour and per GB it processes, plus its
  public IPv4 address; an interface endpoint by the hour in each Availability Zone and per GB. See
  [VPC pricing](https://aws.amazon.com/vpc/pricing/) and
  [AWS PrivateLink pricing](https://aws.amazon.com/privatelink/pricing/). The collector sends and
  receives little data, and if the VPC already has a NAT gateway, nothing is added.

The first deployment, and any change of subnets or security groups, takes a few minutes longer while
Lambda creates the network interfaces. To check the network before the schedule starts, deploy
paused and [run it once by hand](#start-paused-and-run-once-by-hand): a run that can't reach a
destination fails with a connection error or a timeout instead of an invocation summary with
status `ok`.

### Leave the VPC

After the function leaves the VPC, Lambda deletes the function's network interfaces, using the
function's role. That can take about 20 minutes. By default the role loses its EC2 permissions in
the same update that takes the function out, before Lambda is done, so the interfaces are left
behind, and they block deleting the subnets and security groups they use. To avoid that, leave in
two deployments and keep the permissions in the first one:

1. Empty both VPC values and set `KeepVpcPermissions` / `keep_vpc_permissions` to true, in the same
   deployment. If you run 0.4.1 or earlier, use a later version's template or module for it. From
   then on the runs reach Salesforce and Monte Carlo from outside your VPC. If you don't want that,
   for example because you are about to remove the deployment, also [pause](#pause-and-resume) in
   this deployment: `ScheduleState=DISABLED` / `schedule_enabled = false`.

   ```bash
   aws cloudformation deploy ... --parameter-overrides ... \
       SubnetIds= SecurityGroupIds= KeepVpcPermissions=true
   ```

   ```hcl
   # subnet_ids and security_group_ids removed
   keep_vpc_permissions = true
   ```

2. Wait until Lambda has deleted the interfaces. List them with the subnet ids the function had (or
   `Name=group-id,Values=sg-...` with its security groups):

   ```bash
   aws ec2 describe-network-interfaces \
       --filters "Name=description,Values=AWS Lambda VPC ENI-*" \
                 Name=subnet-id,Values=subnet-0123456789abcdef0,subnet-0fedcba9876543210 \
       --query 'NetworkInterfaces[].[NetworkInterfaceId,InterfaceType,Status,Description]' --output text
   ```

   Run it again after a few minutes until it returns nothing, or only interfaces of other Lambda
   functions. Until then, don't delete the stack, run `terraform destroy` or roll back to 0.4.1 or
   earlier: each removes the permissions too early.

   The description names the function an interface was created for, and the second column is its
   type. If one that names this function is still there after 30 minutes:

   - `lambda`: another function with the same subnets and security groups still uses it. Leave it.
   - `interface`: Lambda left it behind. [Delete it by hand](#delete-interfaces-left-behind).
3. Deploy again with `KeepVpcPermissions=false`, or without `keep_vpc_permissions`, to remove the
   EC2 permissions from the role. `aws cloudformation deploy` keeps the value `true` until you change
   it. Terraform shows a warning at every plan and apply until you remove `keep_vpc_permissions`.

Outside a VPC the kept permissions are only for Lambda: the role still denies them to the function's
own code. While the function is in a VPC, the option changes nothing.

### Delete interfaces left behind

Interfaces are left behind when the function left the VPC without `KeepVpcPermissions` /
`keep_vpc_permissions`, or when `terraform destroy` ran while the function was in the VPC (see
[Remove it](#remove-it)). Run the command in step 2 above and look at the second column:

- `lambda`: Lambda still manages the interface, and it can't be deleted by hand. For an interface
  that is left behind, this changes about 20 minutes after the function left the VPC or was
  deleted.
- `interface`: Lambda has left it behind. Delete it:
  `aws ec2 delete-network-interface --network-interface-id eni-...`.

Only then delete the subnets or security groups, if you no longer need them.

## Write your own infrastructure code

If you deploy the function with your own Terraform, CDK or templates instead of ours, use
`deploy/cloudformation/sfdc-run-events.yaml` or `deploy/terraform` at the release you deploy as the
reference, and keep these the same:

- **One copy at a time:** reserved concurrency 1. Two copies running at once would read and write
  the same state and push runs twice or lose positions.
- **Timeout below the schedule:** 50 seconds, with the schedule every minute, so one run ends
  before the next starts. 512 MB of memory, Python 3.12, handler `app.handler.handler`, the
  architecture of the zip (for a container image, see
  [Deploy the function from it](#deploy-the-function-from-it)).
- **The schedule:** an EventBridge Scheduler schedule, `rate(1 minute)`, input `{}`, no retries and
  at most 60 seconds' event age; and on the function's asynchronous invocation, also 0 retries and
  60 seconds' maximum event age. Retries would only pile up runs that the next minute repeats.
- **The state:** an S3 bucket with versioning (an older checkpoint version is how you recover if
  the state is ever damaged), encryption, all public access blocked, HTTPS only, and a prefix ending
  in `/` that no other collector uses. Expire noncurrent versions after a few days (the templates
  keep them 7 days), but don't let a lifecycle rule expire current objects.
- **The IAM policy:** `secretsmanager:GetSecretValue` on the two secrets (and `kms:Decrypt` through
  Secrets Manager for a customer managed key), `s3:GetObject` and `s3:PutObject` on the state
  prefix, `s3:ListBucket` on the bucket without a prefix condition (the collector needs "not found"
  for a missing object), `logs:CreateLogStream` and `logs:PutLogEvents` on the log group, and in a
  VPC the network interface actions above, with the deny for the function's own code. When the
  function leaves the VPC, keep them until Lambda has deleted its interfaces
  ([Leave the VPC](#leave-the-vpc)).
- **Logs:** the log group `/montecarlo/sfdc-run-events` (the Monte Carlo agent and support look for
  that name), text log format, and a retention period (the templates default to 30 days).
- **The environment variables** the [README](../README.md#configuration) lists, with `EVENT_TYPES`
  set to `data_stream,data_graph,search_index`.
- **The alarms:** errors and throttles on the function (3 of 3 five-minute periods), and the
  push-stalled alarm with its log metric filter on the invocation summary line: the maximum of the
  metric over 2 of 2 five-minute periods above the threshold (1800 seconds by default). Treat
  missing data as not breaching on all three, since a quiet minute has no data. Copy the filter
  pattern from the template: without it, a push that keeps failing raises no alarm, because the
  function itself succeeds.

## Start paused and run once by hand

To check the credentials, permissions and network before the schedule starts, deploy with the
schedule disabled, run the function once yourself, then enable the schedule.

1. Deploy with `ScheduleState=DISABLED` (CloudFormation) or `schedule_enabled = false` (Terraform).
   Everything is created, but nothing runs.
2. Run it once and read the result, which is the run's summary:

   ```bash
   aws lambda invoke --function-name mc-sfdc-run-events summary.json && cat summary.json
   aws logs tail /montecarlo/sfdc-run-events --since 5m
   ```

   `"status": "ok"` means it logged in to Salesforce and read the three channels, and
   `"refresh": "refreshed"` means it loaded the three job lists (`failed` or `skipped_limit` if
   not). If the command reports a `FunctionError` (for example a failed login), or either value is
   anything else, the log lines say what failed; see [Troubleshooting](#troubleshooting).
3. Enable the schedule: deploy again with `ScheduleState=ENABLED` / `schedule_enabled = true`.

The first run saves the collector's starting point in each channel, so runs that happen between that run
and enabling the schedule are still sent, as long as you enable it within about 72 hours (see
[Pause and resume](#pause-and-resume)).

## Check that it works

Within a couple of minutes of deploying:

```bash
aws logs tail /montecarlo/sfdc-run-events --follow --filter-pattern '"invocation summary"'
```

Each run writes several JSON log lines (for example one `subscribed` line per channel, and
`pushed runs` when it sends runs), plus Lambda's own `START`, `END` and `REPORT` lines. The line to
look at is the last one of each run, `invocation summary`, once a minute: its `extra.summary.status`
should be `ok`, and `extra.counters` counts the events read and runs sent. About every 15 minutes,
`extra.summary.refresh` is `refreshed`. In CloudWatch Logs Insights:

```
filter msg = "invocation summary"
| fields @timestamp, extra.summary.status, extra.summary.refresh, extra.summary.read, extra.summary.runs_pushed
| sort @timestamp desc | limit 20
```

`filter msg = "job index refreshed"` shows how many Data Streams, Data Graphs and Search Indexes the
collector found. Runs appear in Monte Carlo on each job's page as Data Cloud jobs run. On its first
run the collector reads the event history Salesforce still keeps (about 72 hours) only to find its
position: runs that ended before the deployment are not sent, so Monte Carlo shows runs from the
deployment on.

If runs are sent (`runs_pushed` above 0) but none appear in Monte Carlo after a few minutes, check
the ETL container UUID first (see [Find the ETL container UUID](#find-the-etl-container-uuid)).

## Upgrade to a new version

Release notes on the [Releases page](https://github.com/monte-carlo-data/sfdc-data-cloud-run-events/releases)
say what changed. Upgrading replaces the function code; the collector continues from its saved
position, so no runs are lost.

Use the template or module and the zip of the same release: the alarms read the log lines of
that version, so mixing releases can leave an alarm that never fires.

### Upgrade with CloudFormation

Download the new zip and template into a folder of their own, check them and copy the zip to your
bucket as in [Deploy with CloudFormation](#deploy-with-cloudformation). Keep the folder of the
version you run now, and leave its zip in your bucket, so you can roll back.

Then look at the stack's current parameters and tags:

```bash
aws cloudformation describe-stacks --stack-name mc-sfdc-run-events \
  --query 'Stacks[0].{Parameters:Parameters,Tags:Tags}'
```

Before you run the `deploy` command below, add to it what applies:

- **It has tags:** pass all of them again, `--tags <key>=<value> <key>=<value>`, on every `deploy`
  (upgrades, rollbacks, pause and resume). A `deploy` without `--tags` can remove the stack's tags,
  also from its resources.
- **`PackageS3Key` is not empty:** pass the new zip's key as well, `PackageS3Key=<new key>`, after
  `PackageVersion`. `PackageVersion` only builds the default key, so without it the function keeps
  the old code.
- **You want to review the change first:** add `--no-execute-changeset`, and continue with
  [Review the change first](#review-the-change-first).

From the new version's folder:

```bash
aws cloudformation deploy \
  --stack-name mc-sfdc-run-events \
  --template-file sfdc-run-events.yaml \
  --capabilities CAPABILITY_IAM \
  --parameter-overrides PackageVersion=<new version>
```

`deploy` keeps every parameter you don't list at its current value. Always upload a new version
under a new key (the default file name includes the version): CloudFormation only updates the
function when the key changes.

Then [check the new version](#check-an-upgrade-or-a-rollback).

#### Review the change first

With `--no-execute-changeset`, `deploy` only creates a change set and prints its ARN. List what it
would change:

```bash
aws cloudformation describe-change-set --change-set-name <change set ARN> \
  --query 'Changes[].ResourceChange.[Action,LogicalResourceId,Replacement]' --output text
```

What it lists depends on the release. When only the code changed between the two versions, expect
one line, `Modify Function False`. More lines mean that the new template, or the parameters or tags
you passed, change other resources too. If the list is what you expect, run the change set:

```bash
aws cloudformation execute-change-set --change-set-name <change set ARN>
aws cloudformation wait stack-update-complete --stack-name mc-sfdc-run-events
```

Then [check the version](#check-an-upgrade-or-a-rollback). If you decide not to run it, delete it:
`aws cloudformation delete-change-set --change-set-name <change set ARN>`.

### Upgrade with Terraform

Change `package_version`, `package_sha256` and the `?ref=` of the module source to the new release,
then `terraform init -upgrade` and `terraform apply`, which shows the changes before you confirm
them. Note the three old values first, or keep them in version control, so you can roll back. If you
set `package_path` or `package_url`, point it at the new zip too: the module takes the zip from
there, whatever `package_version` says.

Upgrading from 0.4.0 or earlier: `package_version` is now required, so set it if your configuration
relied on the module's default.

Then [check the new version](#check-an-upgrade-or-a-rollback).

### Roll back to a previous version

A rollback deploys the previous version's template or module with its zip. Read
[what a rollback changes](#what-a-rollback-changes) first.

Older versions don't have all the inputs:

| Rolling back to | CloudFormation parameters it doesn't have | Terraform inputs it doesn't have |
|---|---|---|
| 0.4.1 or earlier | `KeepVpcPermissions` | `keep_vpc_permissions` |
| 0.3.1 or earlier | also `SubnetIds`, `SecurityGroupIds` | also `subnet_ids`, `security_group_ids` |
| 0.2.1 or earlier | also `TokenCheckAfterSilenceSeconds`, `TokenCheckIntervalSeconds` | also `token_check_after_silence_seconds`, `token_check_interval_seconds` |

With Terraform, remove them from your configuration first if you set them, or it fails with
`Unsupported argument`. With CloudFormation you don't have to: `aws cloudformation deploy` ignores
parameters the template doesn't have, without an error. Either way the older version runs without
those settings. When you upgrade again later, set them again, or the defaults apply.

**CloudFormation:** use the template in the folder you kept for that version. If you no longer have
it, it is still attached to that version's release: download it again as in
[Deploy with CloudFormation](#deploy-with-cloudformation), and copy the zip to your bucket if it
isn't there any more. The templates of 0.4.0 and earlier have no `.sha256` file and no attestation,
so leave out those checks for the template; the zips have both.

Before you run the command below, add to it what applies, as in an upgrade
([Upgrade with CloudFormation](#upgrade-with-cloudformation) shows how to see the stack's tags and
parameters):

- **The stack has tags:** `--tags` with all of them. Without it, the stack may not keep them.
- **`PackageS3Key` is not empty:** the previous zip's key, `PackageS3Key=<previous key>`, after
  `PackageVersion`, or the function keeps the new code.
- **You want to review the change first:** `--no-execute-changeset`, and continue with
  [Review the change first](#review-the-change-first).

Change to that version's folder first: after an upgrade the shell is still in the new version's
folder, and the command would deploy the new template again. If you are somewhere else, use the path
of that folder in the `cd`.

```bash
cd "../sfdc-run-events-<previous version>" && aws cloudformation deploy \
  --stack-name mc-sfdc-run-events \
  --template-file sfdc-run-events.yaml \
  --capabilities CAPABILITY_IAM \
  --parameter-overrides PackageVersion=<previous version>
```

**Terraform:** set `package_version`, `package_sha256` and the `?ref=` back to the previous release
(and `package_path` or `package_url`, if you set them), then `terraform init -upgrade` and
`terraform apply`. First remove the inputs in the table above that the older module doesn't have.

Then [check the version](#check-an-upgrade-or-a-rollback).

### Check an upgrade or a rollback

1. Every log line the collector writes has the running version in its `version` field, without the
   v. Wait for the next run or two, then look for the version you deployed. A run that started
   before the switch can still log the other version. If several collectors share the log group,
   look at the lines whose `extra.lambda_function` is the function you changed.

   ```bash
   aws logs tail /montecarlo/sfdc-run-events --follow --filter-pattern '"invocation summary"'
   ```

2. In the same lines, `extra.summary.status` should be `ok`: see
   [Check that it works](#check-that-it-works).
3. To check the code itself, compare the function's code hash with the zip: see
   [Check what is deployed](#check-what-is-deployed).

### What a rollback changes

Every release so far saves `"version": 1` in `checkpoint.json` and can continue from the state
another saved, with two differences from 0.3.1 on, the first release that skips invalid runs. Rolled
back from 0.3.1 to 0.3.0 or earlier, the collector drops the list of skipped runs, so a skipped run
that is read again is pushed again, rejected again, and holds pushing back as before; and a push
stall recorded by 0.3.1 or later can clear at the next run that reads, so the push-stalled alarm can
clear before the stalled runs are pushed (they are still retried). The other way, a stall recorded
by an earlier version clears only when a push is accepted, Salesforce no longer keeps the saved
position, or that event type is no longer collected.

Releases up to 0.4.1 can also read a `checkpoint.json` saved by a later one. They ignore the rejected
positions it holds (`rejected_positions`) and drop them, so they read the history again as described in
[Expired positions](#expired-positions). If a channel is still on the event before a rejected position
when you roll back, the older release also takes the rejected event for a new one and sends it once more.
For a Data Stream that updates the same run. For a Data Graph or a Search Index, an event that ended a
run then appears as one extra run, with another id. To avoid it, roll back after a new event has arrived
on that channel. A later upgrade starts without the rejected positions.

The template and the module of 0.3.1 and earlier have no VPC inputs. If the function runs in a VPC,
rolling back to them takes it out of the VPC and leaves its network interfaces behind. To avoid that,
[leave the VPC](#leave-the-vpc) first, with a version later than 0.4.1 (upgrade to one if you run
0.4.0 or 0.4.1), and roll back once the interfaces are gone. Otherwise, [delete them by hand](#delete-interfaces-left-behind).

## Pause and resume

Pausing stops the schedule; nothing runs and nothing is read from Salesforce.

Keep the template file of the version you deployed: the CloudFormation commands below deploy the
template you give them, so pausing with a newer template file would also upgrade the stack. Run
them from the folder of the version that is deployed now (`sfdc-run-events-<version>`). If the stack
has tags, add the same `--tags` to these commands too: without it, the stack may not keep them.

- CloudFormation: `aws cloudformation deploy --stack-name mc-sfdc-run-events --template-file sfdc-run-events.yaml --capabilities CAPABILITY_IAM --parameter-overrides ScheduleState=DISABLED`
- Terraform: set `schedule_enabled = false` and apply.

To resume, set `ScheduleState=ENABLED` / `schedule_enabled = true`. The collector continues from
where it stopped and sends the runs that happened in the meantime, **as long as Salesforce still
has those events**. Salesforce keeps these events for about 72 hours. After a longer pause the
saved position has expired: the collector logs the gap, reads again every event Salesforce still
keeps, and sends those runs; runs from before that are not recovered. A run that had already
finished can then show as in progress again in Monte Carlo until its end event is read again.
A channel with no events for longer than that also loses its saved position while the collector
runs; that is logged as a warning and loses nothing (see [Troubleshooting](#troubleshooting)).

**Emergency stop without a deployment:** `aws lambda put-function-concurrency --function-name mc-sfdc-run-events --reserved-concurrent-executions 0`
blocks every invocation immediately (the throttles alarm will fire). To undo it, run the same
command with `--reserved-concurrent-executions 1` (Terraform also restores it on the next
`terraform apply`; a CloudFormation update does not).

## Verify a release

Every release zip has a `.sha256` file next to it, and a build provenance attestation signed by
GitHub Actions. From 0.4.1 on, so does the CloudFormation template, `sfdc-run-events.yaml`. The
templates of 0.4.0 and earlier have neither: the `.sha256` download fails with a 404, and
`gh attestation verify` fails for them.

```bash
# On macOS: shasum -a 256 -c ...
sha256sum -c sfdc-run-events-<version>-arm64.zip.sha256
sha256sum -c sfdc-run-events.yaml.sha256                       # 0.4.1 and later

# Proves the zip was built by this repository's release workflow:
gh attestation verify sfdc-run-events-<version>-arm64.zip \
  --repo monte-carlo-data/sfdc-data-cloud-run-events \
  --signer-workflow monte-carlo-data/sfdc-data-cloud-run-events/.github/workflows/release.yml

# The same for the template (0.4.1 and later):
gh attestation verify sfdc-run-events.yaml \
  --repo monte-carlo-data/sfdc-data-cloud-run-events \
  --signer-workflow monte-carlo-data/sfdc-data-cloud-run-events/.github/workflows/release.yml
```

`gh attestation verify` needs the [GitHub CLI](https://cli.github.com/) 2.97.0 or later (older
versions don't match `--signer-workflow` strictly), logged in to any GitHub account
(`gh auth login`, or a token in `GH_TOKEN`). `--signer-workflow` checks that the attestation
was made by the release workflow, not only by some workflow of the repository. A successful check
exits with status 0.

The command downloads the attestation from `api.github.com` and the Sigstore trust root from
`*.sigstore.dev` (for example `tuf-repo-cdn.sigstore.dev`), so it needs outbound HTTPS to both.
Without it, it fails with an error such as `failed to create TUF client`. If your network blocks
those hosts, download both files on a machine that can reach them and verify offline. For the
template, run the same commands with `sfdc-run-events.yaml` in place of the zip:

```bash
# On a connected machine: writes sha256:<digest of the zip>.jsonl, and the trust root
gh attestation download sfdc-run-events-<version>-arm64.zip --repo monte-carlo-data/sfdc-data-cloud-run-events
gh attestation trusted-root > trusted_root.jsonl

# On the offline machine, with the zip and both files
gh attestation verify sfdc-run-events-<version>-arm64.zip \
  --repo monte-carlo-data/sfdc-data-cloud-run-events \
  --signer-workflow monte-carlo-data/sfdc-data-cloud-run-events/.github/workflows/release.yml \
  --bundle "sha256:<digest of the zip>.jsonl" --custom-trusted-root trusted_root.jsonl
```

### Check what is deployed

Compare the function's code hash with the zip. Lambda reports the SHA-256 in base64:

```bash
aws lambda get-function-configuration --function-name mc-sfdc-run-events --query CodeSha256 --output text
openssl dgst -sha256 -binary sfdc-run-events-<version>-arm64.zip | base64
```

For a function deployed from a [container image](#build-a-container-image), Lambda reports the
image's digest instead; compare it with the digest `docker push` printed:

```bash
aws lambda get-function --function-name mc-sfdc-run-events --query Code.ResolvedImageUri --output text
```

## Build your own zip

You can build the zip from source instead of using the release, for example to review exactly
what runs in your account. You need Python 3.12, `git` and access to PyPI.

```bash
git clone https://github.com/monte-carlo-data/sfdc-data-cloud-run-events.git
cd sfdc-data-cloud-run-events
git checkout v<version>
scripts/build.sh --version <version>   # or: scripts/build.sh --version <version> arm64
ls dist/                    # sfdc-run-events-<version>-arm64.zip, ...-x86_64.zip and their .sha256 files
```

`--version` is the release you checked out, without the v. The release workflow passes the same value
from the tag: it is written into the zip's `app/__init__.py`, which the collector reports in its logs
and its `User-Agent`, and into the file names. Without it, the build reports the development version
`0.0.0-dev` (the value in the repository) and doesn't match the release. Releases of 0.4.0 and
earlier take no `--version`: their version is in the repository, and `scripts/build.sh` alone
builds them.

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
releases are built) and macOS have given the same checksums. Built with the release's `--version`, your
build should therefore match the release's `.sha256`. If it doesn't, the usual cause is a different compression library (the zlib
Python uses) or a different `pip` (`build.sh` uses the one pinned in `requirements-dev.lock`):
the contents are the same but the bytes are not. To compare contents rather than bytes, unzip both and diff the folders.

## Build a container image

If your account can only run container images built from your own base images, build the collector
as a container image and deploy the Lambda function from it (package type `Image`) instead of from
the zip. The function still runs on Lambda, with the same settings; only the way its code is
delivered changes. The image needs files that releases 0.3.1 and earlier don't have
(`deploy/container/`), so build from 0.4.0 or later.

Steps: build the image from your base image, check it locally, push it to Amazon ECR, deploy the
function from its digest, and repeat for each upgrade.

### What the image contains

`deploy/container/Dockerfile` has two targets; you pass your base image as `BASE_IMAGE` (required,
there is no default):

| Your base image | Build target | What the Dockerfile adds |
|---|---|---|
| An AWS Lambda Python 3.12 base image (`public.ecr.aws/lambda/python:3.12`), or an image built from one | `lambda` (the default) | The files of the release zip, with the same content, in `/var/task`, and the command `app.handler.handler` |
| Any other Linux image with Python 3.12 | `generic` | The same files, plus the AWS Lambda runtime interface client (`awslambdaric`) and `boto3`, pinned with hashes in `deploy/container/runtime-client.lock`; entrypoint `/opt/sfdc-run-events/python/bin/python3.12 -m awslambdaric` (see below), command `app.handler.handler` |

The `generic` target carries its own `boto3` because the zip relies on the one in Lambda's
runtime. It is the version the tests run with, which can be newer than the Lambda runtime's.

A base image for the `generic` target needs Linux with glibc 2.34 or later (not Alpine or another
musl-based image) and Python 3.12 as `python3.12` on the `PATH` set in the image, at
`<installation>/bin/python3.12` (a virtual environment, or a shim such as pyenv's, is fine). Lambda
sets its own `PATH`, so the build links `/opt/sfdc-run-events/python` to that installation or
virtual environment and starts Python by its full path: it is the same Python, with the same virtual
environment, as `python3.12` in your image, and the build fails if it isn't. It needs no CA
certificates: the collector and `boto3` use the certificate bundles of the packages in the image.
Any `USER` works: the build installs as root, the final image keeps your base image's user, and
Lambda runs it as its own non-root user on a read-only file system (everything the Dockerfile adds
is readable by all users). Both targets end by importing the collector on the final image, so a base
image that can't run it fails the build (for example `ImportError: cannot import name 'cygrpc'` on
Alpine).

The packages are installed in `BUILD_IMAGE`, by default the same image as `BASE_IMAGE`. It needs
Python 3.12 with `pip` and `venv`; if your base image has no `pip`, pass another of your images as
`--build-arg BUILD_IMAGE=<image>`. Nothing from it reaches the final image except the installed
files.

The `generic` target adds packages that the release zip and `NOTICE` don't include (`awslambdaric`,
`simplejson`, `snapshot-restore-py`, `boto3`, `botocore`, `s3transfer`, `jmespath`,
`python-dateutil`, `six`, `urllib3`). Each comes under its own licence, kept in its `*.dist-info`
folder in the image: Apache-2.0 for `awslambdaric`, `snapshot-restore-py`, `boto3`, `botocore` and
`s3transfer`; MIT for `jmespath`, `six` and `urllib3`; MIT or AFL-2.1 for `simplejson`; BSD or
Apache-2.0 for `python-dateutil`.

### Build it

You need Docker 25 or later with `buildx`. Build from a clean clone: the build context takes the
`.py` files under `app/`, so a stray local file there would reach the image (the checks below would
show it). Build one image per architecture and deploy it to a function of the same architecture:
Lambda does not run multi-architecture images, and some dependencies contain compiled code.
`--provenance=false` is required for Lambda.

```bash
git clone https://github.com/monte-carlo-data/sfdc-data-cloud-run-events.git
cd sfdc-data-cloud-run-events
git checkout v<version>

# An AWS Lambda Python 3.12 base image, or one built from it:
docker buildx build --platform linux/arm64 --provenance=false --load \
  -f deploy/container/Dockerfile --build-arg BASE_IMAGE=<your base image> \
  --build-arg SFDC_RUN_EVENTS_VERSION=<version> -t sfdc-run-events:<version>-arm64 .

# Any other base image with Python 3.12:
docker buildx build --platform linux/arm64 --provenance=false --load \
  -f deploy/container/Dockerfile --target generic --build-arg BASE_IMAGE=<your base image> \
  --build-arg SFDC_RUN_EVENTS_VERSION=<version> -t sfdc-run-events:<version>-arm64 .
```

`SFDC_RUN_EVENTS_VERSION` is the release you checked out, without the v; it is the version the collector reports,
as in the release zip. Without it the image reports `0.0.0-dev` and its `app/__init__.py` differs
from the release zip's. Images of 0.4.0 and earlier take no `SFDC_RUN_EVENTS_VERSION`: their version is in the
repository.

Without `BASE_IMAGE`, the build stops with `base name (${BUILD_IMAGE}) should not be blank`
(`BUILD_IMAGE` defaults to `BASE_IMAGE`). A successful build prints four `InvalidDefaultArgInFrom`
warnings because `BASE_IMAGE` and `BUILD_IMAGE` have no default; they are expected.

For x86_64, use `--platform linux/amd64`. Every package is installed from a lock file with hash
checking, as the same prebuilt wheels `scripts/build.sh` puts in the zip.

**Without access to PyPI.** Pass a pip configuration file as a build secret; it is not stored in
the image, so it can hold mirror credentials, and the hashes are checked whatever the source:

- An internal mirror: `pip.conf` with `[global]` and `index-url = https://<your mirror>/simple`,
  and `--secret id=pipconf,src=pip.conf`.
- Pre-downloaded packages: on a connected machine, download them into a folder (`m=aarch64` for
  arm64, `m=x86_64` for x86_64):

  ```bash
  m=aarch64
  mkdir -p wheels
  docker run --rm -v "$PWD:/repo:ro" -v "$PWD/wheels:/wheels" -e m=$m python:3.12-slim sh -c '
  set -e
  for lock in /repo/requirements-dev.lock /repo/requirements.lock /repo/deploy/container/runtime-client.lock; do
    pip download --require-hashes --no-deps --only-binary=:all: \
      --implementation cp --python-version 3.12 \
      --platform manylinux_2_34_$m --platform manylinux_2_28_$m --platform manylinux2014_$m \
      --platform any -d /wheels -r $lock
  done'
  ```

  Any machine with Python 3.12 and `pip` can run the same `pip download` commands: the `--platform`
  options pick the wheels for the target architecture and glibc 2.34 whatever machine downloads
  them. `requirements-dev.lock` holds the build-only tools (`grpcio-tools` and a pinned `pip`),
  which don't reach the image. Then build with a `pip.conf` holding `[global]`, `no-index = true`
  and `find-links = /wheels`, adding `--build-context wheels=./wheels --secret id=pipconf,src=pip.conf`
  to the build command. That build needs no network apart from pulling your base image.

### Check it before you deploy it

These run locally and make no AWS calls.

- Its files match the release zip of the same version and architecture (check the zip as in
  [Verify a release](#verify-a-release)):

  ```bash
  mkdir -p zip image
  unzip -q sfdc-run-events-<version>-arm64.zip -d zip
  cid=$(docker create --platform linux/arm64 sfdc-run-events:<version>-arm64)
  docker cp "$cid:/var/task/." image/ && docker rm "$cid"
  diff -r zip image
  ```

  For the `lambda` target, `diff` prints nothing, apart from any files your own base image already
  had in `/var/task`. For `generic`, it prints only `Only in image:` lines for the packages listed
  above (`awslambdaric`, `runtime_client.cpython-312-*.so`, `simplejson`, `snapshot_restore_py.py`,
  `boto3`, `botocore`, `s3transfer`, `jmespath`, `dateutil`, `six.py`, `urllib3` and their
  `*.dist-info` folders).
- Lambda's runtime starts it and calls the handler, under the
  [runtime interface emulator](https://github.com/aws/aws-lambda-runtime-interface-emulator):

  ```bash
  vars=(-e AWS_REGION=us-east-1 -e AWS_EC2_METADATA_DISABLED=true -e DRY_RUN=true
    -e SFDC_SECRET_ARN=arn:aws:secretsmanager:us-east-1:111122223333:secret:example
    -e STATE_S3_URI=s3://example-bucket/state/)

  # lambda target: AWS Lambda base images include the emulator.
  docker run --rm -d --name sfdc-test --platform linux/arm64 -p 9000:8080 "${vars[@]}" \
    sfdc-run-events:<version>-arm64

  # generic target: copy the emulator out of an AWS Lambda base image (or download it from the
  # link above, save it as rie/aws-lambda-rie and chmod +x it) and start the image's entrypoint
  # and command through it.
  mkdir -p rie
  cid=$(docker create --platform linux/arm64 public.ecr.aws/lambda/python:3.12)
  docker cp "$cid:/usr/local/bin/aws-lambda-rie" rie/ && docker rm "$cid"
  docker run --rm -d --name sfdc-test --platform linux/arm64 -p 9000:8080 "${vars[@]}" \
    -v "$PWD/rie:/aws-lambda:ro" --entrypoint /aws-lambda/aws-lambda-rie \
    sfdc-run-events:<version>-arm64 /opt/sfdc-run-events/python/bin/python3.12 -m awslambdaric \
    app.handler.handler

  # Then, for either:
  curl -s --retry 10 --retry-all-errors --retry-delay 1 \
    http://localhost:9000/2015-03-31/functions/function/invocations -d '{}'
  docker stop sfdc-test
  ```

  Without AWS credentials, the expected answer is `"errorType": "NoCredentialsError"` with a stack
  trace through `/var/task/app/handler.py`: the collector started and failed reading the
  Salesforce secret. `Runtime.ImportModuleError` or `exec format error` means a broken image or
  the wrong architecture.

### Push it to Amazon ECR

Use a repository in the function's region, preferably with immutable tags. Lambda does not support
Amazon ECR FIPS endpoints: the repository URI must not contain `ecr-fips`. Whoever pushes needs
`ecr:GetAuthorizationToken`, and on the repository `ecr:BatchCheckLayerAvailability`,
`ecr:InitiateLayerUpload`, `ecr:UploadLayerPart`, `ecr:CompleteLayerUpload`, `ecr:PutImage` and
`ecr:BatchGetImage`.

```bash
aws ecr get-login-password --region us-east-1 \
  | docker login --username AWS --password-stdin 111122223333.dkr.ecr.us-east-1.amazonaws.com
docker tag sfdc-run-events:<version>-arm64 111122223333.dkr.ecr.us-east-1.amazonaws.com/mc-sfdc-run-events:<version>-arm64
docker push 111122223333.dkr.ecr.us-east-1.amazonaws.com/mc-sfdc-run-events:<version>-arm64
```

`docker push` prints the image digest; deploy by digest (`<repository URI>@sha256:<digest>`).

**Let Lambda pull it.** Give the repository this policy before you create the function (with the
repository in the function's account):

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "LambdaECRImageRetrievalPolicy",
      "Effect": "Allow",
      "Principal": { "Service": "lambda.amazonaws.com" },
      "Action": ["ecr:BatchGetImage", "ecr:GetDownloadUrlForLayer"]
    }
  ]
}
```

```bash
aws ecr set-repository-policy --region us-east-1 --repository-name mc-sfdc-run-events \
  --policy-text file://policy.json
```

If the repository has no such statement, Lambda tries to add it when the function is created, which
works only if whoever creates the function has `ecr:GetRepositoryPolicy` and
`ecr:SetRepositoryPolicy`; set it beforehand when the deployer can't have those. AWS's alternative
is to grant the two actions in the identity-based policy of the function's execution role instead
of the repository policy. Whoever creates or updates the function needs `ecr:BatchGetImage` and
`ecr:GetDownloadUrlForLayer` on the repository; according to AWS, it needs
`ecr:GetRepositoryPolicy` and `ecr:SetRepositoryPolicy` only if Lambda is to add the statement
itself. For a repository in another account, both sides must allow the pull: see
[Amazon ECR permissions](https://docs.aws.amazon.com/lambda/latest/dg/images-create.html#gettingstarted-images-permissions).
Keep every image a function uses: Lambda fetches it again from time to time, and the function fails
if it is gone.

### Deploy the function from it

The CloudFormation template and the Terraform module deploy the zip only. Deploy the image with
your own copy of them, changing only the function's code:

| Setting | Zip | Image |
|---|---|---|
| Package type | `Zip` | `PackageType: Image` / `package_type = "Image"` |
| Code | `Code.S3Bucket` and `S3Key` / `filename` | `Code.ImageUri` / `image_uri`: `<repository URI>@sha256:<digest>` |
| Handler | `app.handler.handler` | Not set; `ImageConfig: { Command: [app.handler.handler] }` / `image_config { command = ["app.handler.handler"] }` (the image's own command has the same value) |
| Runtime | `python3.12` | Not set (Lambda rejects a runtime for an image) |
| Architecture | `arm64` or `x86_64` | The image's architecture |

What to remove from your copy:

- **CloudFormation** (`deploy/cloudformation/sfdc-run-events.yaml`): `Runtime` and `Handler` on
  the function; `Code.S3Bucket` and `Code.S3Key` (replace with `Code.ImageUri`); the
  `PackageS3Bucket`, `PackageS3Key` and `PackageVersion` parameters and their entries in the
  parameter groups; the `DefaultPackageKey` condition. Keep `Architecture`.
- **Terraform** (`deploy/terraform`): `runtime`, `handler`, `filename` and `source_code_hash` on
  `aws_lambda_function.this`, and its `lifecycle` precondition on the zip's checksum (keep the one
  on `subnet_ids` and `security_group_ids`); `package.tf`
  and `fetch_package.sh`; the `package_version`, `package_sha256`, `package_url` and
  `package_path` variables; the `hashicorp/external` provider in `versions.tf`. Keep
  `architecture`. Declare an `image_uri` variable (or set the URI directly), and drop the
  `package_*` arguments from your own module calls and tests (the module's `examples/` and
  `tests/` pass them).

Everything else stays as in the template of the same version: 512 MB, 50 s timeout, reserved
concurrency 1, the log group and `Text` log format, the environment variables, the asynchronous
invoke configuration and the schedule with no retries, both IAM roles, the state bucket, the metric
filter and the alarms (see [What gets created](#what-gets-created)). That includes the optional VPC
settings: `SubnetIds` and `SecurityGroupIds` / `subnet_ids` and `security_group_ids`,
`KeepVpcPermissions` / `keep_vpc_permissions`, the function's `VpcConfig` / `vpc_config` and the
role's network interface statements work the same for an image (see
[Run it in a VPC](#run-it-in-a-vpc)). The deployer needs no
`s3:GetObject` on a zip. Lambda can't change an existing function from zip to image: to move,
create the image function under a new name (or remove the old one first) with the same state
bucket (`StateBucketName` / `state_bucket_name`), and never run both at once. A new image function
is `Pending` for a few seconds before it can run.

### Upgrade

Build the new release's tag (from your current base image), check it against the new zip, push it
under a new tag and point the function at the new digest (`ImageUri` / `image_uri`, or
`aws lambda update-function-code --function-name <name> --image-uri <repository URI>@sha256:<digest>`).
Lambda resolves a tag to a digest when you deploy, so pushing to an existing tag doesn't update the
function. Apply the new release's template or module changes to your copy too. Roll back by
deploying the previous digest. After either, check the running version as in
[Check an upgrade or a rollback](#check-an-upgrade-or-a-rollback). Rebuild the same way when you
update your base image.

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

**In a VPC**, deleting the CloudFormation stack takes up to about 20 minutes longer: CloudFormation
waits until Lambda has deleted the function's network interfaces, if you can call
`ec2:DescribeNetworkInterfaces`, and only then deletes the role.

`terraform destroy` doesn't wait: it deletes the role seconds after the function, so the interfaces
are left behind, and until they are deleted, the subnets and security groups they use can't be
deleted. `keep_vpc_permissions` doesn't change that by itself, as the permissions go with the role.
Either:

- [leave the VPC](#leave-the-vpc) first (steps 1 and 2), with `schedule_enabled = false` in the same
  apply so the function doesn't run outside the VPC meanwhile, then run `terraform destroy` once the
  interfaces are gone; or
- run `terraform destroy` directly, for example if your AWS policy doesn't allow the function
  outside a VPC, and then [delete the interfaces by hand](#delete-interfaces-left-behind).

## Salesforce API and event usage

Per org, with the default settings:

| What | How much |
|---|---|
| Pub/Sub API subscriptions | 3 channels, connected for a few seconds at the start of each minute's run |
| Events received | One per job status change in Data Cloud, plus a re-delivery if Monte Carlo was unreachable. On its first run, a channel reads every event Salesforce still keeps (about 72 hours), but only events from that run on (less a minute for clock differences) become runs. After Salesforce rejects a saved position, the channel reads every event Salesforce still keeps and sends them all as runs. After a pause longer than about 72 hours, or a channel quiet for that long, these are events it had not read yet; when Salesforce rejects a position while it still keeps older events, they include events it had already read (see [Expired positions](#expired-positions)) |
| REST API calls | 3 list queries every 15 minutes (Data Streams and Data Graphs with SOQL, Search Indexes with the Data Cloud REST API): 288 calls a day when each list fits on one page. Plus the [access token check](#the-access-token-check), one light call made only when no events have arrived for about 3 minutes, and at most one every 6 minutes whatever the events do: close to none in an org whose jobs send events most minutes, at most 192 a day otherwise while Salesforce answers it (see the formula below). So about 290 to 480 calls a day in all with the defaults, plus a few for each token Salesforce stops accepting (see the formula below). No per-job calls |
| Logins | One OAuth token request when a new function instance starts (AWS replaces instances every few hours), and one more each time Salesforce stops accepting the token, for example when the session reaches the session timeout of the integration user or the app, or is ended elsewhere. Otherwise the token is reused while the instance stays warm. A short session timeout means more logins, and each also costs one retried call. Logins are OAuth token requests, counted apart from the REST calls above |

**Lists longer than one page.** A SOQL list returns up to 2,000 records per page, and the Search
Index list one page per call, with the page size Salesforce chooses. Each extra page is one more
call at every refresh:

    REST calls a day ≈ R × P + C + retried calls

- `R` is the number of list refreshes a day: at most 86,400 / `JobRefreshSeconds`, so 96 with the
  default 900 seconds.
- `P` is the number of pages the three lists take together at each refresh: 3 when each fits on one
  page. For example, 5,000 Data Streams take 3 pages, so with one page each of Data Graphs and
  Search Indexes, `P` is 5 and the lists take 96 × 5 = 480 calls a day.
- `C` is the number of token checks: 0 when `TokenCheckIntervalSeconds` is 0. Otherwise it depends
  on how often events arrive, since events show the token is valid: close to 0 when events arrive
  most minutes. It is never more than one check every m minutes between list refreshes, where
  m = ⌊(`TokenCheckIntervalSeconds` + 30) / 60⌋ + 1 (6 with the default 300; see
  [The access token check](#the-access-token-check)), so at most
  R × ⌊(`JobRefreshSeconds` / 60 − 1) / m⌋ a day, give or take start-time jitter: 192 with the
  defaults, whatever the events do.
  This holds while Salesforce answers: a check that gets no answer (a 5xx error, a timeout, a
  network error) proves nothing, so the next run checks again, once a minute until one is
  answered.
- Retried calls: one for each call that Salesforce refused with an expired or revoked token and the
  collector made again after logging in.

### The access token check

Salesforce can stop accepting the collector's access token before it expires, for example when the
session reaches its timeout or is ended elsewhere. The Pub/Sub API doesn't report this as an error:
the subscription simply receives no events. Only a REST call shows that the token was refused, so
the collector then logs in again and reads in the same run. No event is lost while this lasts: the
saved position doesn't move, and the events are read once a new token is in use.

The collector keeps the token while its function instance stays warm, and before reading makes
one light REST call (`GET /services/data/v62.0/`) unless one of these shows that Salesforce still
accepts it:

- events received from the Pub/Sub API within `TokenCheckAfterSilenceSeconds` /
  `token_check_after_silence_seconds` (default 120). An event delivered again counts too: with a refused
  token it would not arrive. So while a channel receives the event at a
  [rejected position](#expired-positions) in every run, this check is not needed and not made;
- a login, a check or a job list refresh within `TokenCheckIntervalSeconds` /
  `token_check_interval_seconds` (default 300). This holds whatever the events do, so there is at
  most one check per interval while Salesforce answers it (see `C` under
  [Salesforce API and event usage](#salesforce-api-and-event-usage)).

Each sign is dated at the start of the run that saw it, and each setting is given 30 more seconds,
so a run that starts a few seconds early or late doesn't move a check. With runs a minute apart, a
setting of `x` seconds puts the check in the ⌊(x + 30) / 60⌋ + 1st minute. With the defaults, the
token is checked in the third minute without events, unless a check, login or list refresh is less
than 6 minutes old, and then about every 6 minutes while no events arrive. A run that starts more
than about 15 seconds off its minute can move a check one minute earlier or later. A silence
longer than the interval (for example 3600 / 300) means no check for the whole silence after any
events; without events, the token is still checked every interval. A check that finds the token
refused logs in again, and the run reads with the new token.

The settings trade REST calls for how quickly runs resume after Salesforce stops accepting the
token. Estimates computed from this rule, with the default 15-minute list refresh, each list on one
page and runs a minute apart, not counting the calls a refused token costs:

| Settings (silence / interval) | REST calls a day, events most minutes | REST calls a day, at most (any event pattern) | Delay before runs are read again after the token is refused |
|---|---|---|---|
| `120` / `300` (defaults) | about 290 | about 480 | 3 to 6 minutes after events stop: up to 6 when a check or list refresh ran just before |
| `120` / `120` | about 290 | about 700 | about 3 minutes |
| `300` / `300` | about 290 | about 480 | about 6 minutes |
| any / `0` (never check) | about 290 | about 290 | up to the list refresh interval (15 minutes) |

A refused token also costs one login and one retried call, whatever the setting. If the Pub/Sub API
itself refuses the token with an authentication error, the collector logs in again and reads in the
same run without waiting for the check. It doesn't do so for a token less than 5 minutes old: if a
new login doesn't cure the refusal, the collector logs in at most once every 5 minutes.

How often Salesforce stops accepting a token early depends on the org: the session timeout of the
integration user or the connected app, and other sessions of the same user. Other integrations that
sign in as the same Salesforce user can end the collector's session. If the collector's
integration user is shared with other integrations, give the collector a user of its own.

**Pub/Sub API calls and the daily API request limit.** Salesforce documents the daily API request
limit as covering the REST, SOAP, Bulk and Bulk 2.0 APIs and most Connect REST APIs, and documents
event delivery allocations for the Pub/Sub API. It doesn't say whether Pub/Sub API calls
(`Subscribe`, `GetSchema`) count toward the daily API request limit. The REST call counts on this
page don't include them.

**Platform event allocation.** Check with Salesforce whether deliveries of the three standard
events count against your org's platform event delivery allocation. The collector receives each
new event once, plus the events it reads again: the retained history each channel reads on its
first run, the events after the saved position when a run fails, times out or can't push to
Monte Carlo, and, when Salesforce rejects a saved position, the retained events of that channel. After
a rejection, the event at that position is also delivered again in every run until a new event arrives
on the channel: up to about 1,440 a day for each rejected position whose event is delivered again (see
[Expired positions](#expired-positions)).
Salesforce reports
its own count in `GET /services/data/v62.0/limits` (`DailyDeliveredPlatformEvents`) and in the
`PlatformEventUsageMetric` object.

If Salesforce answers `REQUEST_LIMIT_EXCEEDED`, the collector skips that list refresh and keeps the
previous list. If the Pub/Sub API answers `RESOURCE_EXHAUSTED`, it stops reading for 15 minutes.

**Measuring it.** Every run logs one `invocation summary` line. Its `extra.counters.rest_calls`
counts requests by endpoint: `token_check`, `soql_DataStream`, `soql_DataGraph` and
`ssot_search_index` are Salesforce REST calls, but `oauth_token` is a login (also counted in
`extra.counters.logins`) and `mc_push` is a request to Monte Carlo, not to Salesforce. A call
retried after a rejected token counts twice, once per attempt. Absent keys mean 0. Daily totals in
CloudWatch Logs Insights:

```
filter msg = "invocation summary"
| fields coalesce(extra.counters.rest_calls.token_check, 0) + coalesce(extra.counters.rest_calls.soql_DataStream, 0)
         + coalesce(extra.counters.rest_calls.soql_DataGraph, 0) + coalesce(extra.counters.rest_calls.ssot_search_index, 0) as sf_rest,
         coalesce(extra.counters.logins, 0) as login_count,
         coalesce(extra.counters.rest_calls.mc_push, 0) as mc_push
| stats sum(sf_rest) as salesforce_rest_calls, sum(login_count) as logins, sum(mc_push) as monte_carlo_requests by bin(1d) as day
| sort day asc
```

If several collectors share the log group, add `| filter extra.lambda_function = "<function name>"`
after the first line.

**The token check in each run.** The `invocation summary` line of a run that reached reading also
says what it decided about the [access token check](#the-access-token-check):

| Field under `extra.summary` | Meaning |
|---|---|
| `token_check` | `skipped_events_recent`: events within the silence prove the token. `skipped_capped`: the silence was reached, but a check, login or list refresh made before it is within the interval, so the check waits. `skipped_rest_recent`: a check, login or list refresh made during the silence is within the interval. `checked_after_silence`: the first check after events stopped. `checked_interval`: a later check, or one with no events since the function instance started. `off`: `TokenCheckIntervalSeconds` is 0 |
| `token_check_result` | Only when a check ran: `accepted`, `rejected` (Salesforce refused the token; the collector logged in again), `throttled` (API request limit reached), `no_time`, `failed` (another error; also counted in `errors.token_check`) or `login_failed` |
| `seconds_since_events`, `seconds_since_check`, `seconds_since_login` | Age, at the start of the run, of the last events read, the last REST answer (check or list refresh) and the last login. `null` when unknown, for example in the first run of a new function instance |

Decisions per hour:

```
filter msg = "invocation summary" and ispresent(extra.summary.token_check)
| stats count(*) as runs by bin(1h) as hour, extra.summary.token_check as decision, extra.summary.token_check_result as result
| sort hour desc
```

Runs that skipped the check have no `result`.

### Expired positions

Salesforce stops accepting a channel's saved position once it no longer
keeps the events around it. The `invocation summary` line counts each one:

| Counter under `extra.counters` | Meaning |
|---|---|
| `replay.expired_after_quiet` | Salesforce rejected the channel's saved position, and the collector had read the channel to its end within the last 48 hours: no event was missed (logged as a warning). Usually the channel had no event for longer than Salesforce keeps events |
| `errors.replay_id_invalid` | The collector had not read the channel to its end within the last 48 hours (or doesn't know when it last did): events from before the oldest one Salesforce keeps may be missing (logged as an error) |
| `replay.rejected_positions_full` | Releases after 0.4.1. Salesforce rejected more than 200 positions of one channel within four days, more than the collector remembers (logged as a warning, see below) |
| `replay.reread_events` | Releases after 0.4.0. At least this many events Salesforce delivered again after a rejected position that the collector had already read (logged as a warning, see below) |

In both cases the collector reads the channel again from the oldest event Salesforce keeps.

When a position expires because the channel was quiet, every event before it has expired too, so
Salesforce delivers only the events published after it: they are new, and nothing is read twice.
Salesforce can also reject a position while it still keeps older events (for example a damaged or
edited `checkpoint.json`). The channel is then read again from its oldest kept event: up to about 72
hours of its events, which count against the org's event delivery allocation (see
[Salesforce API and event usage](#salesforce-api-and-event-usage)) and are sent to Monte Carlo again.
A run sent again with the same id is updated in Monte Carlo, not duplicated.

**Known limit: a Data Graph or Search Index run can appear twice.** The id of these runs contains the
time of the first event the collector reads for the run. A run appears a second time, under another id,
when all of these are true:

- Salesforce rejected the channel's saved position while it still kept events the collector had already
  read, so it delivers them again;
- the run had already finished and been sent to Monte Carlo;
- Salesforce no longer keeps the event that opened the run, but still keeps a later event of the same
  run, such as the one that ended it.

The second run has the same final status and a start time that is too late; the first one doesn't change.
On a busy channel this should be rare, because the run must have started just before the oldest event
Salesforce keeps and ended just after it. It is more likely on a quiet channel after Salesforce rejects
the position of the event that ended a run: the collector then keeps the position of the event before it,
often the one that opened the run. If no new event arrives for about 72 hours, that event expires first.
If Salesforce then rejects its position too while it still keeps the event that ended the run, that event
is read again on its own and appears as a second run.

The collector doesn't detect or remove the second run. Data Stream runs are not affected: each of their
events carries the start time of its run, so their id stays the same. A rollback to 0.4.1 or earlier can
also cause one extra run: see [What a rollback changes](#what-a-rollback-changes).

When the channel had been read to its end within the last 48 hours, the collector tells these events
from new ones by their creation time against the saved `read_at`, logs `re-read events already
collected after a rejected saved position` with their count in `reread_events`, and counts them in
`replay.reread_events`. The count is normally a lower bound:

- events read in the runs since `read_at` was last saved (it is saved at most once an hour) are
  delivered again but not counted;
- a re-read that doesn't finish in one run (`complete: false`) is counted only in that run: the
  next runs read the rest without counting it.

It can be too high in one case: Salesforce delivered the event at a rejected position again but not yet
the newer events after it, so `read_at` became current before they were read. If the position is then
rejected before they arrive, they are counted as read before, and the rejection is logged as a quiet
expiry and not as a possible gap. They are still collected if Salesforce keeps them.

`complete: true` means the run reached an event created after `read_at`, or the end of the channel.
The collector remembers a rejected position for four days (`rejected_positions` in `checkpoint.json`)
and doesn't save it again. When the re-read ends at that position, it saves the position of the event
before it, so the history is read again only once for each rejection. Until a new event arrives on the
channel, each run then receives the event at the rejected position again. It is counted in `events` but
not in `replay.reread_events`, and is sent to Monte Carlo once for each re-read. If Salesforce also
rejects the earlier position, the channel is read again once more and the collector goes back one more
event. Each run then receives the events at all the rejected positions after the saved one: one event a
minute for each of them.

It remembers at most 200 rejected positions per channel. If Salesforce rejects more than 200 positions of
one channel within four days, whether or not new events arrive in between, the collector forgets the
oldest ones. It can then save one of those again and read the history again in every run, until
Salesforce accepts a position or the events expire. It logs `too many rejected positions to remember`
and counts `replay.rejected_positions_full`. It doesn't stop reading, because it
could then miss new events. If you see that warning, [pause the collector](#pause-and-resume) for less than 72
hours and contact Monte Carlo support.

Releases up to 0.4.1 don't remember the position: while Salesforce keeps rejecting it and no new event
arrives, they read the whole history again in every run. A large count on a busy channel can be
followed by `RESOURCE_EXHAUSTED`; the collector then pauses reading (see
[Troubleshooting](#troubleshooting)). In the run that logs `replay_id_invalid` the collector can't
tell old events from new ones, so it doesn't count them.

`checkpoint.json` records, under `read_at`, when each channel was last read to its end. The time is
updated at most once an hour. It is dropped when a read receives events but stops before reaching the
channel's end (for example at the end of the read budget while catching up on a backlog). It is never
newer than the last event read on the channel, except when a read:

- ends with a keep-alive, which Salesforce sends when there is nothing more to deliver;
- receives nothing: this only keeps the time fresh while the collector runs;
- receives only events at rejected positions that an earlier run already handled: this counts as
  reaching the channel's end and makes the time current, also when it was old or missing.

A channel can therefore log `errors.replay_id_invalid` once although nothing was lost, when its saved
position expires after it stayed quiet and:

- the collector was paused for more than about an hour, or pushes or checkpoint saves failed that long;
- the collector was upgraded from a version without `read_at`;
- the last event read on the channel had been created more than about two hours before it was read:
  on a first install that finds an old event Salesforce still keeps, or when the collector catches up
  after a pause;
- the last read that received events on the channel stopped before its end.

It can also happen when a re-read ends at a rejected position without receiving the event at the latest
rejected one, and Salesforce rejects a position again in the very next run. One run later the time is
current again.

In the other cases the channel keeps an older time, or none, until its next event or keep-alive. This
errs on the side of reporting a possible gap, and it clears by itself with the channel's next event.

## Runs Monte Carlo rejects

Monte Carlo checks each push as a whole. When it rejects one, the collector does one of two things:

- **It names runs as invalid only because of their values** (HTTP 400 that lists the runs, where
  every message on every listed run is a value Monte Carlo does not accept: `unallowed value ...`,
  `max length is ...`, `min length is ...`, `max value is ...` or `min value is ...`): the collector
  first records those runs as skipped in `checkpoint.json` (under `skipped_runs`), then logs one
  `Monte Carlo rejected a run as invalid; skipped it` error for each, with its `job_source_id`,
  `run_source_id`, status, event time and the fields Monte Carlo rejected (`rejected_fields`), and
  sends the other runs again at once. Those runs never appear in Monte Carlo; a Data Graph or
  Search Index run whose closing event is skipped stays in progress there. A skipped run is
  recognised by its full content for 4 days (at most 1,000 are remembered), so reading the same
  events again (after a failed push, for example) doesn't send it again; a later event about the
  same run that changes it is sent as usual. A push can go through at most three such rounds before
  it is retried like any other failure. If the collector can't record the skip, it skips nothing
  and retries the push. If time runs out after a skip, the run reports `push_failed` and the rest
  of the runs are sent after the wait described below.
- **Anything else is retried, nothing is skipped:** a 400 that doesn't name runs, that also carries
  an error about the request itself (such as one about the resource), or that has any other message
  on a listed run (a missing, unknown, empty or null field, or a value of the wrong
  type: those come from the shape of what the collector sends, not from one run), a request too
  large for Monte Carlo (HTTP 413), other rejections (422), throttling (429), a rejected ingestion
  key (401 or 403), a Monte Carlo error (5xx) or no answer. The collector keeps the runs and its
  position and tries again with an increasing wait (1 minute, doubling to 15 minutes). The
  push-stalled alarm fires if this lasts longer than its threshold.

**Limit on skips.** A rejection is skipped only if its runs keep the total skipped within 24 hours
at 20 or fewer. Otherwise none of its runs is skipped and the push is retried like any other
failure (logged as `Monte Carlo named invalid runs, but too many were skipped recently; retrying
them instead`, counted in `errors.skip_limit`), so pushing stalls and the push-stalled alarm fires.
Once earlier skips leave the 24-hour window, a rejection that fits is skipped again; one that names
more than 20 runs is never skipped and stalls pushing until it is fixed. Error messages longer than Monte Carlo accepts
(4,096 characters) are cut before sending, so a long failure reason never gets a run skipped.

| Counter under `extra.counters` | Meaning |
|---|---|
| `runs.skipped_invalid` | Runs skipped in this run because Monte Carlo named them as invalid (each also logged as an error) |
| `runs.skipped_again` | Runs skipped earlier that were built again from re-read events and not sent |
| `errors.push_invalid` | Pushes Monte Carlo rejected as invalid and not resolved by a skip (HTTP 400, 413 or 422): retried |
| `errors.skip_limit` | Pushes not skipped because of the limit on skips: retried |

Find skipped runs:

```
filter msg = "Monte Carlo rejected a run as invalid; skipped it"
| fields @timestamp, extra.job_source_id, extra.run_source_id, extra.rejected_fields
| sort @timestamp desc
```

The push-stalled alarm clears once a push is accepted, or once the collector has read past every
run that failed without them becoming runs again (for example because their job was deleted), when
Salesforce no longer keeps the position it saved, or when that event type is no longer collected.
A stall recorded by an earlier version clears only when a push is accepted, Salesforce no longer
keeps the saved position, or that event type is no longer collected. A stall caused only by events
held for a job missing from the job lists clears only when a push is accepted, and so does one where
the batch that failed was later skipped entirely while the collector knew no position for its
channel.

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

The collector doesn't need a Monte Carlo agent. This section is only for an optional feature: if
you run a Monte Carlo agent on AWS in the **same account and region** as the collector, you can
let it read the collector's logs. It needs Monte Carlo agent v1.15.10 or later. Monte Carlo
support can then look at them through the agent while helping you, without asking you for
exports. The agent reads `/montecarlo/sfdc-run-events` in its own account and region only; it
can't reach a collector elsewhere.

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
If reading the logs fails, the error says which part is missing:

| Error | What to do |
|---|---|
| `sfdc-run-events logs are not enabled on this agent: add /montecarlo/sfdc-run-events to MCD_ALLOWED_LOG_GROUPS` | Add the log group to `MCD_ALLOWED_LOG_GROUPS` on the agent, as above |
| `sfdc-run-events is not deployed, or the agent role cannot read the sfdc-run-events log group: set the agent role on the collector stack` | Deploy the collector's stack with the agent's role name (`MonteCarloAgentRoleName` / `monte_carlo_agent_role_name`) |
| `sfdc-run-events is not deployed: its log group was not found in the agent's account and region` | The collector isn't deployed in the agent's account and region |
| `agent too old to read sfdc-run-events logs; upgrade the agent` | Upgrade the Monte Carlo agent to v1.15.10 or later |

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
| Stack fails: *SubnetIds and SecurityGroupIds must both be set* | Give both `SubnetIds` and `SecurityGroupIds`, or neither |
| Stack update fails when you first set `SubnetIds`: *The provided execution role does not have permissions to call CreateNetworkInterface on EC2* | A timing failure: the update adds the EC2 permissions to the role and moves the function into the VPC together, and Lambda checked the role before the new permissions reached it. The stack rolls back; deploy again with the same values. Terraform retries this by itself. With your own infrastructure code, give the role the permissions (see [Write your own infrastructure code](#write-your-own-infrastructure-code)) |
| `Runtime.ImportModuleError` mentioning `cygrpc`, `_rust` or `.so` | The zip's architecture doesn't match `Architecture` / `architecture` |
| `invalid_grant` from Salesforce | JWT Bearer setup: user not pre-authorized for the connected app, certificate doesn't match the private key, wrong `username` or `client_id`, or a sandbox without `SalesforceLoginUrl=https://test.salesforce.com` |
| `AccessDeniedException` reading a secret | Wrong ARN, the secret is in another region, or it uses a customer managed KMS key that wasn't passed as `SecretsKmsKeyArn` |
| `AccessDenied` from S3 | With an existing bucket: its policy or default KMS encryption blocks the function. Allow the function's role, or use a bucket created by the stack |
| In a VPC: connection errors or timeouts reaching Secrets Manager or S3 (such as `EndpointConnectionError` or `ConnectTimeoutError`), Salesforce, `api.pubsub.salesforce.com` or Monte Carlo, or `Task timed out after 50 seconds` | The subnets have no outbound route or the security group blocks it. Check the subnets' route table (`0.0.0.0/0` to a NAT gateway), the security group's outbound rules (TCP 443 and 7443) and, with VPC endpoints, that Secrets Manager and S3 are reachable. See [Run it in a VPC](#run-it-in-a-vpc) |
| `401` or `403` from Monte Carlo | The ingestion key in the Monte Carlo secret is wrong, revoked or doesn't have the Ingestion scope. A 403 with `Resource not authorized for this integration key` means the key is limited to resources that don't include the ETL container's UUID: use a key that isn't limited to resources, or one that includes that UUID |
| Runs are sent (`runs_pushed` above 0, no `push_failed`) but none appear in Monte Carlo | `MonteCarloEtlContainerUuid` / `monte_carlo_etl_container_uuid` is not the UUID of the connection's ETL container, often because the UUID on the integration's page was used. Monte Carlo accepts the pushes and ignores the runs, so the collector reports no error. Get the right UUID ([Find the ETL container UUID](#find-the-etl-container-uuid)) and deploy again with it. Runs sent with the wrong UUID are not recovered. Also check that the jobs are listed in Monte Carlo under that container: runs for jobs it doesn't list are ignored too, and with ETL job collection on several connections of one org, only the configured container's jobs get runs |
| Timeouts connecting to Salesforce or Monte Carlo | Outbound HTTPS is blocked; the function needs internet access to the hosts listed in [What it does](#what-it-does). In a VPC, see [Run it in a VPC](#run-it-in-a-vpc) |
| Errors alarm | The function failed in every 5-minute period for 15 minutes. The log line before the error says what failed. Nothing is lost while it fails: each run retries from the saved position |
| Push-stalled alarm | Monte Carlo has refused or failed every push for longer than the threshold. The function keeps running and retrying, so the errors alarm stays quiet. Search the logs for `push_failed`: a `401`/`403` means the ingestion key (see above); `5xx` or timeouts mean Monte Carlo or the network is unavailable and it clears by itself; `Monte Carlo rejected the batch as invalid` names the first and last run of the batch and part of the response, so send that line to Monte Carlo support. Runs Monte Carlo names one by one for their values are skipped instead and don't stall pushing, unless `Monte Carlo named invalid runs, but too many were skipped recently; retrying them instead` is logged: the limit on skips was reached, so send those lines to Monte Carlo support too (see [Runs Monte Carlo rejects](#runs-monte-carlo-rejects)). Nothing is lost while this lasts, as long as it is resolved within the time Salesforce keeps events |
| `Monte Carlo rejected a run as invalid; skipped it` error; `runs.skipped_invalid` in the invocation summary | Monte Carlo refused that run's values, so the collector skipped it: it never appears in Monte Carlo. `rejected_fields` says which field Monte Carlo refused and why. Send the line to Monte Carlo support; runs after it are not affected |
| Throttles alarm | Invocations couldn't start because the previous one was still running (each waits up to 60 s, then is dropped), or the emergency stop is on. Occasional throttles are harmless; the next run catches up |
| `saved replay id expired after a quiet period` warning; `replay.expired_after_quiet` in the invocation summary | Salesforce no longer accepts a channel's saved position, and the collector had read that channel to its end within the last 48 hours, so every event after the position is still kept: no event was missed. The collector reads the channel from the oldest event Salesforce keeps. Usually the channel had no event for longer than Salesforce keeps events (about 72 hours), which is common for Search Indexes and Data Graphs: the oldest kept event is then newer than the expired position, the next event is collected as usual, and there is nothing to do. If Salesforce rejected the position while it still kept older events, the collector also reads events it had already read, and the `re-read events already collected after a rejected saved position` warning below follows (see [Expired positions](#expired-positions)) |
| `re-read events already collected after a rejected saved position` warning; `replay.reread_events` in the invocation summary | Salesforce rejected a channel's saved position while it still kept older events, so it delivered events the collector had already read again: `reread_events` is at least how many in this run (see [Expired positions](#expired-positions) for what is not counted). They count against the org's event delivery allocation; their runs are sent again. A run sent again with the same id is updated in Monte Carlo, not duplicated; for an exception with Data Graphs and Search Indexes, see [Expired positions](#expired-positions). `complete: false` means the run ended before the re-read did: it continues in the next runs, which don't count it. In releases up to 0.4.1 both warnings can repeat until a new event arrives on the channel; later releases read the history again only once for each rejected position, up to 200 positions of one channel within four days (after that, `too many rejected positions to remember` is logged). Nothing to do for a single occurrence. If it repeats, check that nothing else writes `checkpoint.json` (see [Expired positions](#expired-positions)) |
| `saved replay id rejected (expired or invalid)` error ending in `(gap)`; `errors.replay_id_invalid` in the invocation summary | The saved position of a channel had expired, and the collector had not read that channel to its end in the last 48 hours. The collector re-reads every event Salesforce still keeps. Runs older than that (about 72 hours) are missing in Monte Carlo, and a finished run can show as in progress until its end event is read again. If the last read was less than 72 hours before, nothing may have been lost: the collector reports a possible gap because it cannot tell. Some cases log this once although nothing was lost, for example a quiet channel after a pause of more than about an hour or after an upgrade; see [Expired positions](#expired-positions) |
| `auth.token_rejected_rest` or `auth.token_rejected_pubsub` in the invocation summary | Salesforce stopped accepting the access token before it expired, for example because a session of the same user ended elsewhere. The collector logs in again in the same run and reads normally, so occasional counts are expected. Runs read in the minutes before were delayed by a few minutes (see [The access token check](#the-access-token-check)). A count in every run means each new token is rejected too: check the integration user's session settings and that no other process revokes its tokens |
| `auth.token_rejected_pubsub` and `errors.pubsub_internal` in most runs, with `pubsub rejected a new access token` warnings | The Pub/Sub API refuses even a new token. Salesforce documents this error for sessions locked to the IP address they started from (Setup, Session Settings, *Lock sessions to the IP address from which they originated*): the function's outbound IP address can change between calls. Turn that setting off for the integration user's sessions, or ask Salesforce support. The collector keeps its position and logs in at most once every 5 minutes meanwhile |
| `errors.token_check` in the invocation summary | The [access token check](#the-access-token-check) failed for a reason other than a rejected token (network, timeout, Salesforce error). The run reads with the token it has; repeated counts point to a network or Salesforce problem. A check that gets no answer (a 5xx error, a timeout, a network error) is made again in the next run, so while that lasts there is one token check a minute |
| Runs arrive in Monte Carlo several minutes late from time to time, with no error | Usually a token Salesforce stopped accepting, found by the next [access token check](#the-access-token-check) or list refresh (an `auth.token_rejected_rest` count and `token_check_result` `rejected` in the run that caught up; see "The token check in each run" under [The access token check](#the-access-token-check)). Lower `TokenCheckAfterSilenceSeconds` or `TokenCheckIntervalSeconds` to find it sooner, at the cost of more REST calls |
| `errors.event_processing` in the invocation summary | An event couldn't be turned into a run (for example a malformed or unexpected payload). The collector skips that event and goes on with the rest, so that run may be missing or stay in progress in Monte Carlo. The ERROR line `could not build runs from an event; skipping it` names the channel, the event's replay id and the error type (not the event's content); send it to Monte Carlo support. The errors alarm doesn't fire for this, because the invocation still succeeds |
| `"status": "read_error"` in the invocation summary, with a `subscription ended with an error` warning; counters such as `errors.pubsub_unavailable` | Reading a channel ended with an error: `read_errors` names the channel and the gRPC status Salesforce returned (for example `UNAVAILABLE`, when the Pub/Sub API is briefly unavailable). The channel keeps its saved position and the next run reads it again, so an occasional one is harmless. If it repeats in every run, check outbound access to `api.pubsub.salesforce.com` on port 7443, and, for `PERMISSION_DENIED`, the integration user's Read access to the platform events |
| `errors.unknown_status` in the invocation summary, with a `unknown run status` warning | Salesforce sent a run status this version doesn't know. The run is kept as in progress and the warning names the job and the status; upgrade the collector or tell Monte Carlo support |
| Runs for a new Data Stream don't appear | New jobs are picked up at the next list refresh (15 minutes); events for them are held until then |

## Parameter reference

| CloudFormation | Terraform | Default | Meaning |
|---|---|---|---|
| `PackageS3Bucket` | — | required | Bucket holding the zip (same region) |
| `PackageS3Key` | — | `sfdc-run-events-<version>-<arch>.zip` | Key of the zip |
| `PackageVersion` | `package_version` | the release's own version (template attached to a release); required otherwise, and always required in Terraform | Release to deploy, such as `1.2.3` |
| — | `package_sha256` | required to download | Expected SHA-256 of the zip |
| — | `package_url` | the GitHub release asset | Where to download the zip from |
| — | `package_path` | — | Local zip; skips the download |
| `Architecture` | `architecture` | `arm64` | `arm64` or `x86_64`; must match the zip |
| `SalesforceSecretArn` | `salesforce_secret_arn` | required | Salesforce secret |
| `SalesforceLoginUrl` | `salesforce_login_url` | `https://login.salesforce.com` | `https://test.salesforce.com` for a sandbox (JWT Bearer only) |
| `MonteCarloSecretArn` | `monte_carlo_secret_arn` | required | Monte Carlo ingestion key secret |
| `SecretsKmsKeyArn` | `secrets_kms_key_arn` | — | Customer managed KMS key of the secrets |
| `MonteCarloEtlContainerUuid` | `monte_carlo_etl_container_uuid` | required | UUID of the Salesforce Data Cloud connection's ETL container in Monte Carlo, not the UUID on the integration's page ([how to find it](#find-the-etl-container-uuid)) |
| `MonteCarloIngestEndpoint` | `monte_carlo_ingest_endpoint` | `https://integrations.getmontecarlo.com` | Monte Carlo ingestion endpoint |
| `FunctionName` | `function_name` | `mc-sfdc-run-events` | Function, schedule and alarm names |
| `ScheduleState` | `schedule_enabled` | `ENABLED` / `true` | Pause or resume |
| `JobRefreshSeconds` | `job_refresh_seconds` | `900` | Job list refresh interval (minimum 300) |
| `TokenCheckAfterSilenceSeconds` | `token_check_after_silence_seconds` | `120` | Check the Salesforce access token with one REST call once no events have arrived for this long, plus 30 seconds: about 3 minutes with the default (see [The access token check](#the-access-token-check)) |
| `TokenCheckIntervalSeconds` | `token_check_interval_seconds` | `300` | At most one check per this long, plus 30 seconds, after the last check, login or list refresh, whatever the events do: about every 6 minutes with the default; `0` never checks it |
| `StateBucketName` | `state_bucket_name` | create one | Existing bucket for state |
| `StatePrefix` | `state_prefix` | `sfdc-run-events/` | Key prefix for state objects |
| `SubnetIds` | `subnet_ids` | — | Subnets to run the function in a VPC; comma-separated for CloudFormation, a list for Terraform (see [Run it in a VPC](#run-it-in-a-vpc)). 0.4.0 and later |
| `SecurityGroupIds` | `security_group_ids` | — | Security groups for the function in a VPC; set together with the subnets. 0.4.0 and later |
| `KeepVpcPermissions` | `keep_vpc_permissions` | `false` | `true` keeps the role's EC2 network interface permissions after the function leaves the VPC, until Lambda has deleted its interfaces (see [Leave the VPC](#leave-the-vpc)). Later than 0.4.1 |
| `CreateLogGroup` | `create_log_group` | `true` | `false` for a second deployment in the account and region |
| `LogRetentionDays` | `log_retention_days` | `30` | Log retention |
| `PushStalledAlarmSeconds` | `push_stalled_alarm_seconds` | `1800` | How long runs may wait to reach Monte Carlo before the push-stalled alarm fires (minimum 300) |
| `AlarmSnsTopicArn` | `alarm_sns_topic_arn` | — | SNS topic for alarm notifications |
| `MonteCarloAgentRoleName` | `monte_carlo_agent_role_name` | — | Execution role name of a Monte Carlo agent in the same account and region; lets it read the collector's logs |
| — | `tags` | `{}` | Tags for every resource |

The function's environment variables are set from these parameters; see the
[README](../README.md#configuration) for the full list.
