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
- `sfdc-run-events.yaml`, the CloudFormation template for that version (its `PackageVersion`
  defaults to the release), from 0.4.1 on with a `.sha256` and a build provenance attestation too.

The Terraform module is in [`deploy/terraform`](deploy/terraform); reference it at a release tag
and set `package_version` to the same release (it is required).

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
| `scripts/release_version.py` | The release version: from the tag, written into a build, checked in the zips and the release's template; release notes |
| `scripts/check_versions.py` | Fails if the repository pins a release version (in code, templates, the Terraform module, examples, tests or docs); run by CI and the release workflow |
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
scripts/build.sh                                   # dist/sfdc-run-events-0.0.0-dev-{arm64,x86_64}.zip
scripts/smoke_test.sh dist/sfdc-run-events-0.0.0-dev-arm64.zip
```

`scripts/build.sh --version <version>` builds as a release of that version would (the release
workflow passes the tag's version).

Deployment templates:

```bash
uvx cfn-lint deploy/cloudformation/*.yaml
terraform -chdir=deploy/terraform init -backend=false
terraform -chdir=deploy/terraform validate
terraform -chdir=deploy/terraform test
terraform fmt -check -recursive deploy/terraform
```

## Releasing

The version comes from the release tag; nothing in the repository is edited for a release.
`app/__init__.py` says `0.0.0-dev`, the CloudFormation template's `PackageVersion` and the Terraform
module's `package_version` have no default, and the docs write `<version>`. CI fails if a concrete
version creeps back in (`scripts/check_versions.py`).

**Who can release.** A repository ruleset lets only repository admins create, update or delete tags
matching `v*`. Publishing a release with a new tag, pushing a bare tag, and the recovery steps
below that delete a tag all need a repository admin.

To release, on GitHub: **Releases > Draft a new release**, choose a new tag `v<major>.<minor>.<patch>`
(for example `v1.2.3`) on `main`, click **Generate release notes**, add anything customers must know
(see below), and **Publish release**.

Publishing creates the tag, and the tag starts the [release workflow](.github/workflows/release.yml),
which:

1. puts a notice on the release that its files are being built, and makes it a pre-release so
   that a release without its files is never the Latest one (it records whether the release was a
   pre-release and the Latest one, to restore that at the end);
2. refuses a tag that isn't `vX.Y.Z`, runs the tests, builds both zips with the tag's version
   (written into `app/__init__.py` in the zip), checks that they report it and imports them in the
   Lambda image;
3. renders the release's `sfdc-run-events.yaml` with `PackageVersion` defaulting to the tag's
   version, checks it and lints it;
4. attests the zips and the template, attaches them and their `.sha256` files to the release,
   appends the checksums to the notes (the notes you wrote or generated are kept), removes the
   notice, and restores the pre-release and Latest state the release had: a release you published as
   a pre-release stays one, and a release that was Latest is Latest again unless a higher version
   became Latest meanwhile.

It takes about ten minutes. Pushing a bare tag `vX.Y.Z` also works: the workflow then creates the
release, as a draft with generated notes, and publishes it once its files are attached; GitHub
picks the Latest release by date and version. If a draft release for that tag already exists (saved
earlier from the UI), the workflow attaches the files to that draft and publishes it.

Only a new tag starts the workflow, and the workflow only runs on a tag that is on `main` (it fails
otherwise). A release created for a tag that **already exists** builds nothing: for example
re-creating a release after deleting only the release, or creating the release by hand after a
bare-tag run failed. Its page then has no files and no notice. Either re-run the tag's original
workflow run (Actions > Release, the run for that tag, **Re-run all jobs**), which attaches the files
to the release now there, or delete the tag as well and publish again so the tag is new.

**What the notes must say.** Anything that changes what a customer has to do: a new required input
or setting, a changed default, a removed input. When a release needs the module or template of the
same release (new inputs, new alarms that read new log lines), say so, so that nobody pairs an older
module `?ref=` with the new zip. The first release after 0.4.0 must say that the Terraform
`package_version` is now required and has no default: a configuration that relied on the default
fails at `terraform plan` until it sets `package_version`.

**If the workflow fails** after you published, the release has no files or only some, and the
workflow replaces the notice with a warning not to deploy the release; it stays a pre-release, so it
isn't the Latest one. Customers can see it, so act
on it soon:

- A transient failure (a runner, a download, PyPI, the GitHub API): **Re-run failed jobs** on the
  workflow run. A re-run never replaces a file already attached (it stops if a rebuilt file
  differs), and when it succeeds it removes the warning and restores the release's state.
- A failure in the code at the tag (or a tag not on `main`): the tag can't be fixed in place.
  Delete the release and its tag (Releases > the release > Delete, then
  `git push --delete origin v<version>`; a repository admin), merge the fix, and publish a new
  release. Reuse the version only if nobody can have deployed it (it never had files); otherwise
  take the next one.

**Without releasing**, run the workflow by hand: Actions > Release > Run workflow, on any branch,
with a version such as `0.0.0`. That dry run builds and checks the zips and the template for that
version and uploads them as workflow artifacts; it never creates or changes a release.

Keep [immutable releases](https://docs.github.com/en/code-security/supply-chain-security/understanding-your-software-supply-chain/immutable-releases)
off for this repository: the workflow attaches the files after the release is published, which an
immutable release refuses.

## Third-party

`proto/pubsub_api.proto` is Salesforce's published Pub/Sub API definition from
[forcedotcom/pub-sub-api](https://github.com/forcedotcom/pub-sub-api) (CC0-1.0).

## Security

To report a vulnerability, follow [SECURITY.md](SECURITY.md); please don't open a public issue.

## License

Use of this software is subject to the terms in [LICENSE](LICENSE). The release zips also contain
third-party packages under their own licenses, listed in [NOTICE](NOTICE).
