# ABSC - AWS Batch Schedule Collector

**See one day of your EventBridge schedules on a single timeline: what was planned, what ran, and what failed.**

[![Release](https://img.shields.io/github/v/release/y-miyazaki/absc)](https://github.com/y-miyazaki/absc/releases/latest)
[![Go version](https://img.shields.io/github/go-mod/go-version/y-miyazaki/absc)](go.mod)
[![License](https://img.shields.io/github/license/y-miyazaki/absc)](LICENSE)
[![CI](https://github.com/y-miyazaki/absc/actions/workflows/on-ci-push-go.yaml/badge.svg)](https://github.com/y-miyazaki/absc/actions/workflows/on-ci-push-go.yaml)

![Timeline of scheduled jobs with succeeded and failed runs](docs/image/html-viewer-overview.png)

Scheduled jobs on AWS are spread over EventBridge Rules, EventBridge Scheduler, and regions, and their results are in another console for each service. ABSC is a single command that collects the schedules, matches them with the runs of Lambda, ECS, Batch, Glue, and Step Functions, and writes one HTML page that you can open, search, and share.

## Why ABSC

- **Failures first.** The page counts the schedules with failed runs. One click leaves only those.
- **Plan and result together.** Scheduled slots and actual runs share a 24-hour timeline in 10-minute slots, so overlaps and quiet hours are easy to see.
- **Missing runs are listed.** For enabled `cron()` schedules whose target has run tracking, scheduled slots without a run are shown on the page and written to a CSV file.
- **Nothing to host.** The output is static HTML with the data inside. It opens from disk, offline, or from any web server.
- **Read-only.** ABSC needs only read permissions, and there is an [IAM policy](#aws-permissions) to copy.
- **Ready for automation.** The same data is in `schedules.json`, and ABSC runs in [GitHub Actions](#ci-execution).

Select a schedule to see its settings and all of its collected runs:

![Failed schedules with the detail panel open](docs/image/html-viewer-failed-runs.png)

_The screenshots show sample data._

## Quick Start

You need AWS credentials with [read-only permissions](#aws-permissions), and Go for this way to install. [Prebuilt binaries](#using-release-targz) are available too.

```bash
# 1. Install
go install github.com/y-miyazaki/absc/cmd/absc@latest

# 2. Collect yesterday's schedules and runs
absc --region ap-northeast-1 --timezone Asia/Tokyo

# 3. Open the timeline (use xdg-open on Linux)
open ./output/*/schedules/index.html
```

Use `--days-ago 0` for today (slots later in the day are then listed as missing runs too), and a comma-separated `--region` for several regions. All files are in `./output/{account-id}/schedules/`.

## Table of Contents

- [Installation](#installation)
- [Usage](#usage)
- [Collected Data](#collected-data)
- [Output Format](#output-format)
- [Configuration](#configuration)
- [Examples](#examples)
- [Development](#development)
- [Contributing](#contributing)
- [License](#license)

## Installation

### Using Go Install

```bash
go install github.com/y-miyazaki/absc/cmd/absc@v1.0.22
```

### Using Release tar.gz

You can download a prebuilt release tarball from the Releases page and install it quickly. The examples below use the `v1.0.22` release.

Available platforms:

- Linux (amd64, arm64)
- macOS (amd64, arm64)
- Windows (amd64)

Linux (AMD64) example:

```bash
VERSION=v1.0.22 && curl -L https://github.com/y-miyazaki/absc/releases/download/${VERSION}/absc-linux-amd64.tar.gz | tar -xzf - && sudo mv absc /usr/local/bin/ && sudo chmod +x /usr/local/bin/absc
```

macOS (ARM64) example:

```bash
VERSION=v1.0.22 && curl -L https://github.com/y-miyazaki/absc/releases/download/${VERSION}/absc-darwin-arm64.tar.gz | tar -xzf - && sudo mv absc /usr/local/bin/ && sudo chmod +x /usr/local/bin/absc
```

Notes:

- The release typically ships an `checksums.txt` file. Verify the checksum before installing in production.
- `checksums.txt` is signed with cosign (keyless); the signature bundle is `checksums.txt.sigstore.json`. Each archive also has an SBOM (`<archive>.sbom.json`).
- For Windows, download the `.tar.gz` asset from the Releases page and extract the `absc.exe` binary.
- `go install` is convenient for development. Release tarballs are preferable when you want a pinned binary such as `v1.0.22`.

### Build from Source

```bash
git clone https://github.com/y-miyazaki/absc.git
cd absc
go build -o absc ./cmd/absc
```

### Verify Installation

```bash
absc --help
```

## Usage

### Basic Commands

```bash
# Collect schedules in the default region
absc

# Collect schedules from multiple regions
absc --region ap-northeast-1,us-east-1

# Use a specific AWS profile
absc --profile production

# Render in a specific timezone
absc --timezone Asia/Tokyo

# Select an older calendar day window
absc --days-ago 3

# Increase collector concurrency
absc --max-concurrency 10

# Limit the number of collected runs per target
absc --max-results 100

# Write to a custom output base directory
absc --output-dir /path/to/output
```

`--days-ago` selects a calendar-day window in the chosen timezone (`0=today`, `1=yesterday`, `2=two days ago`). ABSC always anchors the display and CloudTrail collection window to that day's `00:00:00` and collects exactly one day (`00:00:00` to `24:00:00`).

In the generated HTML viewer and errors page, the account header is displayed as `accountName(accountID)` when `--account-name` is set and the account name can be resolved.

See [docs/specification.md](docs/specification.md) for the exact timeline window model.

### Exit Status

ABSC exits with `1` when it cannot run: invalid options, failed AWS configuration or credential check, or failure to create the output directory or write a file.

Collection errors for a region or service do not fail the run. The output files are written with partial data, the errors are listed in `errors.html` and the `errors` field of `schedules.json`, and the exit status is `0`. This includes calls cut off by `--timeout` during collection, so check `errors` when you run ABSC in CI.

### Command-Line Options

```text
GLOBAL OPTIONS:
   --profile string                AWS profile to use [$AWS_PROFILE, $AWS_DEFAULT_PROFILE]
   --region string, -r string      AWS region(s) to use (comma-separated list accepted) (default: "ap-northeast-1") [$AWS_DEFAULT_REGION]
   --timezone string               IANA timezone (default: "UTC")
   --output-dir string, -D string  Output base directory (default: "./output")
   --days-ago int                  Calendar day offset (0=today, 1=yesterday) (default: 1)
   --max-concurrency int           Max concurrent resource collectors (default: 5)
   --max-results int               Max executions/jobs per target (default: 144)
   --include-non-slot-runs         Include runs that do not overlap scheduled slots in output
   --account-name                  Resolve account display name via account:GetAccountInformation
   --timeout duration              Overall command timeout (default: 10m0s)
   --help, -h                      show help
   --version, -v                   print the version
```

## Collected Data

### Schedule Sources

ABSC currently collects schedules from the following AWS sources:

- EventBridge Rules with schedule expressions (cron/rate)
- EventBridge Rules with event patterns (event-triggered)
- EventBridge Scheduler schedules

EventBridge Rules are read from the `default` event bus only. Scheduler schedules are read from all schedule groups. A rule with several targets appears as one entry per target.

### Target Classification

ABSC classifies targets for display in the HTML timeline. Common target services include:

- Lambda
- ECS
- Batch
- Glue
- Step Functions
- EC2
- RDS
- Redshift
- EventBridge
- Other

### Execution History Enrichment

Run enrichment is action-capability based for known target kinds. Primary measurable actions use service-native history sources, and other known actions fall back to CloudTrail request history. Current native runtime coverage is:

- Step Functions executions
- AWS Batch jobs
- ECS task runs
- Glue job runs
- Lambda invocations derived from CloudWatch Logs

Additional CloudTrail-backed request history is used for:

- Non-primary actions on Lambda, ECS, Batch, Glue, and Step Functions targets
- Request-oriented actions for EC2, RDS, and Redshift targets (EventBridge Scheduler `aws-sdk` targets only)

Lambda invocations are read only from the `/aws/lambda/<function-name>` log group, so functions that log to a custom log group show no runs. When a function has more runs than `--max-results`, the newest ones are kept.

Runs are matched to the target resource, not to the schedule that started them. For example, a manually started Step Functions execution or Lambda invocation is listed too.

Event-triggered rules and `at()` schedules have no scheduled slots, so their runs are hidden by default. Pass `--include-non-slot-runs` to show them.

ECS note:

- ECS stopped task history from ECS APIs is short-lived (approximately 1 hour).
- A stopped task is shown as failed when it did not start, ran out of memory, or a container exited with an error code. This applies only to tasks the ECS API still returns, and it does not check which containers are essential, so a failing sidecar also marks the task as failed and an essential container killed next to a successful sidecar does not.
- ABSC backfills older ECS schedule windows by reading CloudTrail management events (`RunTask`) and merges them with ECS API results.
- The backfill runs only when the window ended more than 1 hour ago. With `--days-ago 0`, ECS tasks that stopped more than about 1 hour ago can therefore be missing.

CloudTrail-backed runs use request-oriented statuses such as `UPDATE_REQUESTED` and `ACTION_REQUESTED`; they indicate that ABSC observed the action request, not that the service exposes authoritative execution duration. ECS backfill runs are reported as `STARTED`. A request that failed (CloudTrail recorded an `errorCode`) is reported as `FAILED`.

If a target type is not supported for run enrichment, the timeline still shows scheduled slots, but the run list remains empty. ABSC does not apply a generic CloudTrail fallback to unknown target kinds.

Disabled schedules keep previously executed runs inside the lookback window so the timeline can still show recent actual activity.

## Output Format

### Directory Structure

```text
output/
└── {account-id}/
  └── schedules/
        ├── index.html
        ├── errors.html
        ├── slot_run_issues.csv
        ├── schedules.json
        └── assets/
            └── icons/
                └── *.svg
```

### JSON Output

`schedules.json` contains:

- Metadata such as account ID, optional account name, timezone, generation time, and timeline window
- Schedule definitions collected from EventBridge Rules and Scheduler
- Recent run history for supported target services
- Error records grouped by service and region

### HTML Viewer

`index.html` is a timeline viewer backed by the same JSON payload. It provides:

- Account metadata shown as `accountName(accountID)` when available
- Search by schedule name, description, region, trigger, and target. Several words narrow the result, and every word must match
- Filters for service, region, trigger type, run status (failed/completed), and disabled schedules, with a button to clear them when nothing matches
- Number of schedules with failed runs. Selecting it shows only those schedules
- Detail panel with the settings and all collected runs of a schedule. Select `›` or a slot in the row to open it
- Settings for column visibility and width (the description and target columns are hidden by default, so that the timeline fits on the screen)
- Slot/run issue diagnostics with links to `slot_run_issues.csv` and `errors.html`
- Trigger type column showing the schedule expression, or the event pattern `source` values (rule name when there is none)
- Sorting with the schedule, region, description, trigger, or target column header, by mouse or keyboard
- Links from schedule and target names to the AWS Management Console
- Column visibility and width settings saved in the browser's local storage
- Sticky schedule name column
- 10-minute slots across a 24-hour window
- Scheduled slot markers and actual run overlays
- Disabled schedule highlighting
- Success/failed run coloring in overlays and tooltip statuses. Failed runs also have stripes, so that they do not depend on color
- Maximum-result cap indicator when runs are truncated
- Tooltip timezone metadata for each schedule:
  - `expression timezone` (for example, `Asia/Tokyo (UTC+09:00)`)
  - `display timezone` (the CLI timezone used for rendering, for example `UTC`)

The HTML file can be opened directly in a browser because the payload is embedded into the document. Keep the `assets/` directory next to it, otherwise the service icons are not shown.

## Configuration

### Environment Variables

- `AWS_PROFILE` - AWS profile name
- `AWS_DEFAULT_PROFILE` - Alternate AWS profile environment variable
- `AWS_DEFAULT_REGION` - Default AWS region (`AWS_REGION` and the region in your AWS profile are not used; without `--region` or this variable, ABSC uses `ap-northeast-1`)
- `AWS_ACCESS_KEY_ID` - AWS access key
- `AWS_SECRET_ACCESS_KEY` - AWS secret key
- `AWS_SESSION_TOKEN` - AWS session token for temporary credentials

### AWS Permissions

ABSC requires read-only access for the schedule sources and the target services whose execution history you want to inspect.

For normal ABSC usage, it is safer to start with a single base policy like this:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "ReadScheduleDefinitionsAndAccountMetadata",
      "Effect": "Allow",
      "Action": ["account:GetAccountInformation", "sts:GetCallerIdentity", "events:ListRules", "events:ListTargetsByRule", "scheduler:ListSchedules", "scheduler:GetSchedule", "ec2:DescribeInstances"],
      "Resource": "*"
    },
    {
      "Sid": "ReadExecutionHistoryForSupportedTargets",
      "Effect": "Allow",
      "Action": ["states:ListExecutions", "batch:ListJobs", "ecs:ListTasks", "ecs:DescribeTasks", "cloudtrail:LookupEvents", "glue:GetJobRuns", "logs:FilterLogEvents"],
      "Resource": "*"
    }
  ]
}
```

If you only need schedule-definition collection and do not need run enrichment, you can remove the `ReadExecutionHistoryForSupportedTargets` statement. There is no option to turn run enrichment off, so the denied calls are then listed in `errors.html`.

If you prefer to separate permissions, the run-enrichment statement is:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "ReadExecutionHistoryForSupportedTargets",
      "Effect": "Allow",
      "Action": ["states:ListExecutions", "batch:ListJobs", "ecs:ListTasks", "ecs:DescribeTasks", "cloudtrail:LookupEvents", "glue:GetJobRuns", "logs:FilterLogEvents"],
      "Resource": "*"
    }
  ]
}
```

Notes:

- `account:GetAccountInformation` is used to resolve the account display name shown as `accountName(accountID)` in generated HTML and error pages. This API is only called when `--account-name` is enabled.
- `account:GetAccountInformation` is only needed when `--account-name` is passed. You can omit it from the policy if you do not use this flag.
- If you run ABSC from CI/CD or an assumed role and want account display names, add `account:GetAccountInformation` to that role and pass `--account-name`.
- `cloudtrail:LookupEvents` is used for ECS backfill, EC2/RDS/Redshift request history, and non-primary actions.
- If you do not use run enrichment, the second policy block is not required.
- You can scope resources more tightly per service where IAM supports resource-level restrictions.

## Examples

### Multi-Region Timeline

```bash
absc --region ap-northeast-1,us-east-1 --timezone Asia/Tokyo
```

### Older Calendar Day

```bash
absc --days-ago 7 --max-results 200
```

### Separate Output by Profile

```bash
absc --profile production --output-dir ./output/production
absc --profile staging --output-dir ./output/staging
```

### CI Execution

```yaml
name: Collect AWS schedules

on:
  schedule:
    - cron: "0 0 * * *"

jobs:
  collect:
    runs-on: ubuntu-latest
    permissions:
      id-token: write
      contents: read
    steps:
      - uses: actions/checkout@v7

      - uses: actions/setup-go@v7
        with:
          go-version: "1.27.4"

      - uses: aws-actions/configure-aws-credentials@v6
        with:
          role-to-assume: arn:aws:iam::123456789012:role/GitHubActionsRole
          aws-region: ap-northeast-1

      # The assumed role should include account:GetAccountInformation
      # if you want the generated pages to show accountName(accountID).
      # Pass --account-name to enable this feature.

      - name: Install absc
        run: go install github.com/y-miyazaki/absc/cmd/absc@v1.0.22

      - name: Collect schedules
        run: absc --timezone Asia/Tokyo

      - name: Upload artifacts
        uses: actions/upload-artifact@v7
        with:
          name: absc-output
          path: output/
```

## Development

```bash
go test ./...
go build ./cmd/absc
```

For repository-wide contribution guidance, see [CONTRIBUTING.md](CONTRIBUTING.md).

## Contributing

Contributions are welcome. Please review [CONTRIBUTING.md](CONTRIBUTING.md) before submitting changes.

## License

Apache License 2.0. See [LICENSE](LICENSE) for details.
