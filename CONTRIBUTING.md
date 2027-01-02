# Contributing to ABSC

Thank you for your interest in contributing to ABSC! This document provides guidelines and instructions for contributing to the project.

## Table of Contents

- [Getting Started](#getting-started)
- [Development Setup](#development-setup)
- [Development Workflow](#development-workflow)
- [Testing](#testing)
- [Code Style](#code-style)
- [Submitting Changes](#submitting-changes)
- [Adding New Service Collectors](#adding-new-service-collectors)

## Getting Started

1. Fork the repository on GitHub
2. Clone your fork locally
3. Create a new branch for your changes
4. Make your changes
5. Test your changes
6. Submit a pull request

## Development Setup

### Prerequisites

- go 1.27.4 or later
- AWS credentials configured
- golangci-lint (for linting)

### Clone and Setup

```bash
# Clone your fork
git clone https://github.com/YOUR_USERNAME/absc.git
cd absc

# Add upstream remote
git remote add upstream https://github.com/y-miyazaki/absc.git

# Install dependencies
go mod download

# Install development tools
go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@latest
```

## Development Workflow

### Create a Feature Branch

```bash
# Update your local main branch
git checkout main
git pull upstream main

# Create a new feature branch
git checkout -b feature/your-feature-name
```

### Make Changes

1. Write your code following the [Code Style](#code-style) guidelines
2. Add or update tests as needed
3. Update documentation if necessary
4. Run validation locally

### Commit Your Changes

```bash
# Stage your changes
git add .

# Commit with a descriptive message
git commit -m "feat: add support for AWS Service X

- Implement collector for Service X
- Add tests for Service X collector
- Update documentation"
```

## Testing

### Run All Tests

```bash
# Run repository validation
bash scripts/go/validate.sh

# Run validation for a focused directory while iterating
bash scripts/go/validate.sh ./internal/aws/resources/runs
```

### Make Targets

The `Makefile` wraps the common commands. `make help` lists them.

| Target       | What it does                                                                      |
| ------------ | --------------------------------------------------------------------------------- |
| `make build` | Build the `absc` binary                                                           |
| `make test`  | Run tests with the race detector (needs cgo) and write coverage under `coverage/` |
| `make lint`  | Run `golangci-lint`                                                               |
| `make fmt`   | Format with `gofumpt`                                                             |
| `make vet`   | Run `go vet`                                                                      |
| `make vuln`  | Run `govulncheck`                                                                 |
| `make clean` | Remove the binary, `coverage/`, and `dist/`                                       |

### Run Specific Tests

```bash
# Run tests for a specific package
go test ./internal/aws/resources/

# Run a specific test function
go test -run TestEC2Collector ./internal/aws/resources/runs/
```

### Browser Tests

`internal/exporter/cron_browser_test.go` opens the generated HTML in headless Chromium and checks search, sorting, and the detail panel. The tests need `chromium` in `PATH`. Without it they are skipped, except when `CI` is set, where they fail.

```bash
go test -run InBrowser -v ./internal/exporter/
```

### Testing with Real AWS Resources

```bash
# Set environment variables
export AWS_PROFILE=your-test-profile
export AWS_DEFAULT_REGION=ap-northeast-1

# Run the tool
go run ./cmd/absc --region ap-northeast-1
```

## Code Style

### Go Code Style

- Follow [Effective Go](https://golang.org/doc/effective_go.html) guidelines
- Use `gofmt` for formatting (automatically applied by golangci-lint)
- Follow naming conventions:
  - PascalCase for exported functions, types, and constants
  - camelCase for unexported functions and variables
  - snake_case for file names
- Write clear, descriptive comments for exported functions
- Handle errors explicitly - do not ignore errors with `_`

### Running Linters

```bash
# Run golangci-lint
golangci-lint run

# Run with auto-fix
golangci-lint run --fix

# Run specific linters
golangci-lint run --enable-only=errcheck,staticcheck
```

### Code Documentation

- Add package-level documentation at the top of each package
- Document all exported functions, types, and constants
- Use GoDoc format for comments
- Include examples in documentation when helpful

Example:

```go
// Package resources provides collectors for AWS resources.
package resources

// EC2Collector collects EC2 resources including instances, VPCs, and subnets
type EC2Collector struct{}

// Name returns the resource name of the collector.
func (*EC2Collector) Name() string {
    return "ec2"
}
```

## Submitting Changes

### Before Submitting

1. Ensure validation passes: `bash scripts/go/validate.sh`
2. Update tests and docs for behavior changes
3. Update documentation if needed
4. Rebase your branch on the latest main branch

```bash
git fetch upstream
git rebase upstream/main
```

### Create a Pull Request

1. Push your changes to your fork

```bash
git push origin feature/your-feature-name
```

2. Go to the GitHub repository and create a pull request
3. Fill in the pull request template with:
   - Clear description of changes
   - Related issue numbers (if any)
   - Testing performed
   - Screenshots (if applicable)

### Pull Request Review Process

- Maintainers will review your pull request
- Address any feedback or requested changes
- Once approved, your changes will be merged

## Adding New Service Collectors

Use [docs/specification.md](docs/specification.md) for product behavior and [docs/maintenance_notes.md](docs/maintenance_notes.md) for collector design rules before adding a new service collector.

### Quick Overview

1. Identify whether the new target kind has a measurable primary action or only CloudTrail-observable request history.
2. Add or extend the collector under `internal/aws/resources/runs/` and prefer shared helpers in that package before introducing service-specific parsing.
3. Register the collector in [internal/aws/resources/runs/resolver.go](internal/aws/resources/runs/resolver.go) and add scheduler hints only when the collector needs them.
4. Add or update tests for action classification, resource ID extraction, and run parsing.
5. Update [README.md](README.md), [docs/specification.md](docs/specification.md), and [docs/maintenance_notes.md](docs/maintenance_notes.md) when behavior changes.

Collector guidance:

```go
type exampleCollector struct{}

func (*exampleCollector) Service() string { return "example" }

func (c *exampleCollector) runsFromCloudTrailEvent(event *cloudtrailtypes.Event, since time.Time) []cloudTrailActionRun {
    return genericCloudTrailRunsFromEvent(event, since, exampleCloudTrailRequestResourceKeys)
}
```

## Project Structure

```
.
├── cmd/absc/              # Main application entry point
├── internal/
│   ├── aws/             # AWS resource collectors
│   │   └── resources/   # Service-specific collectors
│   ├── exporter/        # Output formatters (JSON, HTML, CSV)
│   └── helpers/         # Helper functions
├── docs/                # Documentation
└── scripts/             # Build and utility scripts
```

## Release Process

### For Maintainers

ABSC uses [GoReleaser](https://goreleaser.com/) with GitHub Actions for automated releases.

#### Creating a New Release

Run `bash scripts/go/release.sh` on an up-to-date `main` (`--dry-run` to preview, or pass `vX.Y.Z`). It raises the patch version written in the documents and Go sources, pushes the commit and starts the release workflow. The manual steps below do the same.

The script needs `git`, an authenticated `gh`, a clean working tree, a local `main` that matches `origin/main`, and an existing `vX.Y.Z` tag. It releases only `vX.Y.Z` versions; use the manual steps for a prerelease. If the commit was pushed but the workflow did not start, run the script again with the same arguments.

1. **Prepare the release**
   - Ensure all changes are merged to `main` branch
   - Update the `version` variable in `cmd/absc/main.go` (reported by `go install` and `go build` binaries) and the version examples in `README.md`
   - Check the commit subjects: GoReleaser builds the release notes from them (groups and excluded prefixes such as `docs:` and `chore:` are set in `.goreleaser.yaml`)

2. **Trigger the release workflow**
   - Go to GitHub Actions → "on-cd-go-releaser" workflow
   - Click "Run workflow"
   - Fill in the parameters:
     - **version**: Release version (e.g., `v1.0.22`, `v1.1.0-beta.1`)
     - **create_tag**: Automatically create git tag (default: true)

3. **Verify the release**
   - Check the workflow execution logs
   - Review the created release on GitHub
   - Test the release binaries

#### Release Workflow Features

- **Automatic builds** for multiple platforms:
  - Linux (amd64, arm64)
  - macOS (amd64, arm64)
  - Windows (amd64)
- **Automatic changelog** generation from git commits
- **Checksum file** generation for integrity verification, signed with cosign (keyless)
- **SBOM** generation for each archive
- **GitHub release** creation with all artifacts

#### Manual Release Using GoReleaser

If you prefer manual releases:

The release configuration also needs `cosign` (checksum signing) and `syft` (GoReleaser's default SBOM tool). `mise.toml` provides neither, so install them separately.

```bash
# Set up mise tools (goreleaser is lazy: it is downloaded on first run)
mise install

# Test release locally (creates snapshot)
goreleaser release --snapshot --clean

# Create a git tag
git tag -a vX.Y.Z -m "Release vX.Y.Z"
git push origin vX.Y.Z

# Run goreleaser (requires GITHUB_TOKEN)
export GITHUB_TOKEN="your-github-token"
goreleaser release --clean
```

#### Version Numbering

Follow [Semantic Versioning](https://semver.org/):

- **MAJOR**: Incompatible API changes
- **MINOR**: New features (backward compatible)
- **PATCH**: Bug fixes (backward compatible)

Examples:

- `v1.0.22` - Stable release
- `v1.1.0-beta.1` - Beta release
- `v1.1.0-rc.1` - Release candidate

## Questions?

- 📖 Check the [Documentation](docs/)
- 🐛 Open an [Issue](https://github.com/y-miyazaki/absc/issues)
- 💬 Start a [Discussion](https://github.com/y-miyazaki/absc/discussions)

Thank you for contributing to ABSC!
