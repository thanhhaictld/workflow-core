# Releasing OutPost.Framework

For a routine preview, merge the generated release PR and approve the deployment.
The workflows calculate the version, write the changelog and create both Git tags.
For example, a bug fix after `0.1.0-preview.2` should produce `0.1.0-preview.3`.

## 1. Merge changes into master

Use [Conventional Commits](https://www.conventionalcommits.org/en/v1.0.0/)
for each commit subject and PR title. The [title check](../.github/workflows/pr-title.yml)
runs on PRs targeting `master`. Squash merge with the PR title as the commit
subject so Release Please can classify the change.

| Example subject | Meaning |
| --- | --- |
| `fix(hub): renew worker leases` | Bug fix |
| `feat(monitor): filter runs by status` | New feature |
| `feat(sdk)!: remove the legacy client` | Breaking change. Include migration instructions in the body. |
| `docs: explain preview releases` | Documentation only. Normally does not start a release. |

See [commit and PR lint](../AGENTS.md#commit-and-pr-lint) for all allowed types.

## 2. Review the release PR

[Release Please](https://github.com/thanhhaictld/outpost-oss/actions/workflows/release-please.yml)
groups releasable changes into a PR titled like `chore(master): release 0.1.0-preview.3`.
Leave it open to collect more changes. Before merging, check that CI passes and
that the proposed version agrees across all four files.

- [VERSION](../VERSION) sets the build and package version.
- [The release manifest](../.release-please-manifest.json) tracks the coordinated version.
- [CHANGELOG.md](../CHANGELOG.md) describes the changes users will receive.
- [The Go sample](../samples/offboarding/go/go.mod) references the matching SDK version with a `v` prefix.

Squash merge the release PR when ready to ship. **Pause other merges to
`master` until publishing finishes.** The publisher checks the branch head
before staging images and again before pushing tags.

## 3. Approve publication

The change to `CHANGELOG.md` on `master` starts
[Publish OutPost](https://github.com/thanhhaictld/outpost-oss/actions/workflows/release.yml).
Open the run for the release commit. The `validate` job checks the version,
builds and tests .NET, Go, PostgreSQL and Monitor, packs the client and builds
a clean consumer. When the run is waiting, the designated reviewer selects
**Review deployments**, selects **release**, then **Approve and deploy**.

The [publish job](../.github/workflows/release.yml) stages Hub and Monitor
images by digest, authenticates to NuGet and checks both Linux architectures.
It pushes `v<VERSION>` and `sdk/go/v<VERSION>` together on the same commit.
The second tag publishes the nested Go module. It then publishes the versioned
images and NuGet client, updates the channel aliases and creates the GitHub
release with the package, checksum and image digests.

## 4. Verify the release

Open [GitHub Releases](https://github.com/thanhhaictld/outpost-oss/releases)
and confirm the expected version and assets. From a checkout of the release
tag, run these PowerShell commands with Git, GitHub CLI and Docker Buildx.

```powershell
$version = (Get-Content -Raw VERSION).Trim()
gh release view "v$version"
git ls-remote origin "refs/tags/v$version" "refs/tags/sdk/go/v$version"
docker buildx imagetools inspect "ghcr.io/thanhhaictld/outpost-framework-hub:$version"
docker buildx imagetools inspect "ghcr.io/thanhhaictld/outpost-framework-monitor:$version"
```

Both refs should show the release commit. Compare the image digests with
`image-digests.txt` and check for `linux/amd64` and `linux/arm64`. Compare the
GitHub package's SHA-256 with `SHA256SUMS`. Verify the [preview Compose bundle](../deploy/preview/README.md).

In a fresh Go module, run `go get github.com/thanhhaictld/outpost-oss/sdk/go@v0.1.0-preview.3`
using the published version. From the tagged checkout, restore and build the
.NET consumer against NuGet.org with a fresh package cache.

```powershell
$consumer = 'tests/release-consumer/ReleaseConsumer.csproj'
$cache = Join-Path ([IO.Path]::GetTempPath()) ([guid]::NewGuid().ToString())
dotnet restore $consumer --packages $cache --source https://api.nuget.org/v3/index.json --no-http-cache
dotnet build $consumer -c Release --no-restore
```

NuGet indexing can take several minutes. Retry the restore if the upload
succeeded but the package is still missing from the public feed.

## Troubleshooting

- **No release PR** — Check for a releasable commit since the last release and
  inspect the Release Please run. On its next run, the workflow changes the
  previous PR label from `autorelease: pending` to `autorelease: tagged` after
  verifying the published GitHub release and both tag SHAs. If needed, run
  Release Please manually on `master` after resolving the underlying failure.
- **Validation or staging failed before tagging** — Confirm both tags are absent
  and `master` still points to the release commit. For transient errors, rerun
  the failed jobs from the original run. Keep the branch-head checks intact.
- **Publication stopped after tagging** — The Go SDK may already be available.
  Compare both refs, registry digests and package contents against the original
  run artifacts. Complete only missing uploads from those verified artifacts.
  Never move tags or overwrite published versions. If outputs differ, resolve
  the discrepancy and prepare a new version.

## Changing release channels

[Release Please configuration](../release-please-config.json) currently selects
preview versioning. Promotion is a separate reviewed change. For example,
to graduate to `0.1.0`, switch `versioning` to `default`, remove `prerelease-type`,
set `prerelease` to `false` and preserve a `Release-As: 0.1.0` footer in the
squash commit body. Review the generated version before merging the release PR.
The publisher maps `-preview.N` to `preview`, `-rc.N` to `rc` and stable versions
to `latest`. Only stable versions update `latest`.

## One-time repository setup

Allow GitHub Actions to create PRs. Configure the `release` environment for
`master` with a reviewer and the `NUGET_USER` secret. Configure NuGet Trusted
Publishing for `thanhhaictld/outpost-oss`, `release.yml` and environment `release`.
Grant the workflow GHCR package write access and check public visibility of
both packages.
