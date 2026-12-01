# MyCloud CI: pinned ARMv7 toolchain and manual validation

This CI is for the MyCloud Gen 2 development forks. It does not publish
releases, tags or container images, or deploy to a NAS.

## Running CI manually

Open Actions in [TorrServer](https://github.com/Mr-Tao/TorrServer/actions)
or [torrent](https://github.com/Mr-Tao/torrent/actions), choose the MyCloud
CI workflow, and select Run workflow. The workflow is registered on master
in both forks. Enter full lowercase 40-character commit SHAs.

- `source_sha`: commit of the repository under test. On master an empty
  value selects the known MyCloud revision (server c08fc120, engine 34f97413);
  on other branches it selects the selected branch's current commit.
- `engine_sha` (TorrServer only): engine commit in Mr-Tao/torrent.
  Default: 34f974132b607f837024bf03d7a4f305271cf5c2.

Example using GitHub CLI (authenticated with Actions write access):

```sh
gh workflow run mycloud-ci.yml -R Mr-Tao/torrent --ref master \
  -f source_sha=34f974132b607f837024bf03d7a4f305271cf5c2

gh workflow run mycloud-ci.yml -R Mr-Tao/TorrServer --ref master \
  -f source_sha=c08fc1205a8b592d1a0c606c5390d4ae37afb020 \
  -f engine_sha=34f974132b607f837024bf03d7a4f305271cf5c2
```

The workflows assume the MyCloud source layout and relevant test packages.
They are not general-purpose build workflows for unrelated upstream commits.
The engine negative control uses a fixed historical test fixture at 34f97413
and restores connection.go from 716ee20. This proves that the original
regression test detects the original failure independently of the chosen
source commit.

## Toolchain

- Go 1.25.7, `GOTOOLCHAIN=local`, `-mod=readonly`.
- Build container: Debian Bullseye, pinned multi-platform image digest
  `sha256:6f519a81440354a85eb592c5f32109ab80605f6b892455983a6f618bf87fabe9`.
- APT main snapshot: `https://snapshot.debian.org/archive/debian/20260701T000000Z/`.
  Only the historical Release expiry check is disabled; signature
  verification remains enabled.
- GCC ARM hard-float cross compiler, ARMhf libc development sysroot,
  `GOOS=linux GOARCH=arm GOARM=7 CGO_ENABLED=1`.
- TorrServer: `-tags=nosqlite -trimpath -buildvcs=false`. Its local module
  replacement requires the engine checkout as a sibling directory.
- Reject ELF files requiring versioned GLIBC symbols newer than 2.31.
- Record source SHAs, image digest, Go/GCC and Debian package versions
  in BUILD-INFO.txt; the server artifact also includes SHA256SUMS.

The selected image and package snapshot are pinned, but GitHub runner
images, host CA bundle and build metadata can change. This is a reproducible
toolchain recipe, not yet a demonstrated bit-for-bit reproducible build.
Historical images and packages are intended only for isolated CI.

## Runtime verification

The ARM64 runner disables binfmt_misc and requires an AArch64 host before
running the pinned ARM32 Bullseye image. The engine executes Go and OpenSSL
SHA-1 tests and focused responsive reader tests; the server executes
`--version` and verifies the artifact checksum. ARM64 and AMD64 race tests
are separate jobs. Artifacts expire after seven days.

A successful CI run is not proof of throughput, memory usage, kernel
compatibility or playback quality on the WD Cortex-A9 device. Keep the
known-good NAS executable for rollback and benchmark on the real device.

## Release safety

The initial workflow registration commits on master contain `[skip ci]`
to avoid firing the existing push-triggered Docker publication workflow.
Existing release workflows are unchanged. Future pushes to TorrServer master
without this marker may still trigger the upstream Docker publishing workflow.
Work on experimental branches unless intentionally publishing.
