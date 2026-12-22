# Salesforce Data Cloud run-events collector for Monte Carlo

Sends the runs of your Salesforce Data Cloud **Data Streams**, **Data Graphs** and **Search
Indexes** to [Monte Carlo](https://www.montecarlodata.com), so Monte Carlo can show their run
history and alert you when one fails.

It runs in your AWS account as a small Lambda function started every minute. Each run reads new
job status events from the Salesforce Pub/Sub API, matches them to the jobs Monte Carlo already
knows, sends the runs to Monte Carlo over HTTPS and saves its position in S3. It only reads from
Salesforce, and it sends run status and error messages, never your Data Cloud records.

**To install it, follow [docs/deployment.md](docs/deployment.md).** It covers prerequisites,
deploying with CloudFormation or Terraform, upgrades, pausing, verifying releases, cost and
troubleshooting.

## Releases

Each [release](https://github.com/monte-carlo-data/sfdc-data-cloud-run-events/releases) has:

- `sfdc-run-events-<version>-arm64.zip` and `sfdc-run-events-<version>-x86_64.zip`, the Lambda
  deployment packages (Python 3.12, code and dependencies at the root, with `LICENSE` and
  `NOTICE`);
- a `.sha256` file for each zip, and a GitHub build provenance attestation;
- `sfdc-run-events.yaml`, the CloudFormation template for that version.

The Terraform module is in [`deploy/terraform`](deploy/terraform); reference it at a release tag.

## Repository layout

| Path | What |
|---|---|
| `app/` | The collector (Lambda handler `app.handler.handler`) |
| `proto/pubsub_api.proto` | Salesforce's Pub/Sub API definition; the client is generated from it at build time |
| `deploy/cloudformation/` | CloudFormation template |
| `deploy/terraform/` | Terraform module, with plan-only tests in `tests/` and an example in `examples/` |
| `deploy/container/` | Dockerfile to build the collector as a Lambda container image from your own base image (see [Build a container image](docs/deployment.md#build-a-container-image)) |
| `.dockerignore` | Limits the image's build context to the files it needs |
| `requirements.txt` | Direct runtime dependencies |
| `requirements.lock` | Every runtime dependency pinned by version and hash; what goes into the zip |
| `requirements-dev.lock` | Same, plus test, lint and build tools |
| `scripts/build.sh` | Builds the zips and their checksums into `dist/` |
| `scripts/lock.sh` | Regenerates the three lock files (`requirements.lock`, `requirements-dev.lock`, `deploy/container/runtime-client.lock`) from `requirements.txt` and `deploy/container/runtime-client.in` (needs [uv](https://docs.astral.sh/uv/)) |
| `scripts/check_versions.py` | Fails if a release pin (template, Terraform module, example, docs) differs from `app.__version__`; run by CI and the release workflow |
| `scripts/smoke_test.sh` | Imports every module of a built zip in the AWS Lambda Python image (needs Docker) |
| `.github/workflows/` | CI on pull requests; the release workflow, run on a `v*` tag |
| `NOTICE` | Third-party packages bundled in the zips, with their licenses; `scripts/check_notice.py` (run by CI) fails if it differs from `requirements.lock` |

## Configuration

The deployment templates set these environment variables on the function:

| Variable | Set from | Meaning |
|---|---|---|
| `SFDC_SECRET_ARN` | `SalesforceSecretArn` / `salesforce_secret_arn` | Secret with the Salesforce credentials (JWT Bearer or client credentials) |
| `SFDC_JWT_AUDIENCE` | `SalesforceLoginUrl` / `salesforce_login_url` | `https://login.salesforce.com`, or `https://test.salesforce.com` for a sandbox (JWT Bearer only) |
| `MC_SECRET_ARN` | `MonteCarloSecretArn` / `monte_carlo_secret_arn` | Secret with the Monte Carlo ingestion key |
| `MC_ETL_CONTAINER_UUID` | `MonteCarloEtlContainerUuid` / `monte_carlo_etl_container_uuid` | UUID of the Salesforce Data Cloud connection's ETL container in Monte Carlo, sent as `resource.uuid` with every push; not the UUID on the integration's page (see [Find the ETL container UUID](docs/deployment.md#find-the-etl-container-uuid)) |
| `MC_INGEST_ENDPOINT` | `MonteCarloIngestEndpoint` / `monte_carlo_ingest_endpoint` | Monte Carlo ingestion endpoint (must be `https://`) |
| `STATE_S3_URI` | state bucket and `StatePrefix` / `state_prefix` | `s3://<bucket>/<prefix>` where the state objects live (the prefix already ends in `/`) |
| `JOB_REFRESH_SECONDS` | `JobRefreshSeconds` / `job_refresh_seconds` | Job list refresh interval |
| `TOKEN_CHECK_AFTER_SILENCE_SECONDS` | `TokenCheckAfterSilenceSeconds` / `token_check_after_silence_seconds` | Seconds without events (plus 30) before one REST call checks the Salesforce token: about 3 minutes with the default 120 (see [The access token check](docs/deployment.md#the-access-token-check)) |
| `TOKEN_CHECK_INTERVAL_SECONDS` | `TokenCheckIntervalSeconds` / `token_check_interval_seconds` | Seconds (plus 30) between token checks, at most one every 6 minutes with the default 300 whatever the events do (a login or list refresh counts as one); `0` = never check |
| `EVENT_TYPES` | fixed | `data_stream,data_graph,search_index`: the three event channels read |

`app/config.py` lists every variable the collector reads, with its default.

## Development

Needs Python 3.12.

```bash
python3.12 -m venv .venv
.venv/bin/pip install --require-hashes -r requirements-dev.lock
mkdir -p gen
.venv/bin/python -m grpc_tools.protoc -Iproto --python_out=gen --grpc_python_out=gen proto/pubsub_api.proto
PYTHONPATH=.:gen .venv/bin/python -m pytest -q tests
.venv/bin/ruff check .
```

To try the handler against a Salesforce org from your shell, with the same environment variables
as the Lambda but local files for the secrets and state, and nothing sent to Monte Carlo:

```bash
SFDC_SECRET_FILE=sfdc.json STATE_DIR=./state DRY_RUN=true PYTHONPATH=.:gen \
  .venv/bin/python -m app.local_run --once
```

This is for testing only, not a supported way to run it.

After changing `requirements.txt` or `deploy/container/runtime-client.in`, run `scripts/lock.sh`
and commit the three lock files; CI fails if they are out of date.

Build and check the zips:

```bash
scripts/build.sh                                   # dist/sfdc-run-events-<version>-{arm64,x86_64}.zip
scripts/smoke_test.sh dist/sfdc-run-events-*-arm64.zip
```

Deployment templates:

```bash
uvx cfn-lint deploy/cloudformation/*.yaml
terraform -chdir=deploy/terraform init -backend=false
terraform -chdir=deploy/terraform validate
terraform -chdir=deploy/terraform test
terraform fmt -check -recursive deploy/terraform
```

## Releasing

1. Set `__version__` in `app/__init__.py` to the new version, update the default `PackageVersion`
   (CloudFormation) and `package_version` (Terraform) and the version in the examples and docs,
   and merge.
2. Tag the merge commit `v<version>` and push the tag. The release workflow checks that the tag
   matches `__version__`, runs the tests, builds both zips, imports them in the Lambda image,
   creates a draft GitHub Release with the zips, their `.sha256` files and the
   CloudFormation template, attests the zips, and only then publishes the release. Re-running a
   failed release never replaces a file that was already uploaded.

## Third-party

`proto/pubsub_api.proto` is Salesforce's published Pub/Sub API definition from
[forcedotcom/pub-sub-api](https://github.com/forcedotcom/pub-sub-api) (CC0-1.0).

## Security

To report a vulnerability, follow [SECURITY.md](SECURITY.md); please don't open a public issue.

## License

Use of this software is subject to the terms in [LICENSE](LICENSE). The release zips also contain
third-party packages under their own licenses, listed in [NOTICE](NOTICE).
