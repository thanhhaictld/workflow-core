# OutPost.Framework preview release

The first preview is `0.1.0-preview.1`. After the release commit lands on
`master`, create `v0.1.0-preview.1` and `sdk/go/v0.1.0-preview.1` on that
same commit. Do not create or push these tags before the release is approved.

Pushing the `sdk/go/v0.1.0-preview.1` tag releases the Go module. The manual
workflow verifies both tags and tests the Go SDK before publishing the Hub and
Monitor images and the .NET REST client. Remote execution, the engine, Hub and
gRPC projects remain source dependencies for development.

At merge time rename the GitHub repository to `thanhhaictld/outpost-oss`,
configure Pages to use GitHub Actions, and create a protected `release`
environment with required reviewers and a master-only deployment rule. Configure
NuGet Trusted Publishing for `OutPost.Framework.Hub.Client` and the
`release.yml` workflow in this repository,
including the `NUGET_USER` environment secret. Configure GHCR package access and
public visibility for `outpost-framework-hub` and `outpost-framework-monitor`.
Run the manual release workflow on the tagged master commit after those settings
and required CI checks are confirmed. The workflow records image manifest
digests as an artifact and in its summary. Review the digests before promoting
or deploying images.

NuGet packages and image tags are independently published. If a run partially
publishes, inspect the registry and NuGet versions and retain its digest
artifact. Confirm every existing package matches the intended release artifacts;
never overwrite or silently replace a different package. The workflow does not
skip duplicate NuGet versions: a partial run needs a controlled recovery that
publishes only the missing files from the validated artifact after comparing
all existing package hashes. If any differ, stop and prepare a new version
rather than moving tags or replacing a published package. Check
that both architectures exist and each registry digest matches the record.

From a clean consumer, restore `OutPost.Framework.Hub.Client` at
`0.1.0-preview.1` and verify it builds without any other OutPost packages. From another
clean directory run `go get github.com/thanhhaictld/outpost-oss/sdk/go@v0.1.0-preview.1`
and build with Go 1.23 or later. Pull each image by recorded digest on both
Linux architectures, verify source labels, start the release Compose bundle,
run a workflow and inspect its actual history in Monitor. Verify the published
Pages site and links at https://thanhhaictld.github.io/outpost-oss/.

The library keeps Workflow Core CLR, wire and persisted identities; it is built
from the Workflow Core engine by Daniel Gerlag and contributors, under the MIT
license in [LICENSE.md](../LICENSE.md). The preview is not a production security
or availability guarantee.
