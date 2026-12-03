#!/usr/bin/env bash
# Stage a verified GitHub Actions build on Nasik, then optionally activate it.
# Run on the workstation, never on the NAS itself.
set -euo pipefail

repo=Mr-Tao/TorrServer
workflow=mycloud-ci.yml
artifact=torrserver-armv7-bullseye
binary=TorrServer-linux-armv7-cachefix-openssl
branch=experiment/pool-gc-telemetry
dest=/mnt/nasik-firefox-build
run=
use=
activate=0

die() { printf 'Error: %s\n' "$*" >&2; exit 1; }
usage() {
    cat <<'EOF'
Usage: deploy-nasik.sh [--branch BRANCH] [--run RUN_ID] [--dest NFS_MOUNT] [--activate]
       deploy-nasik.sh [--dest NFS_MOUNT] --use LOCAL_BUILD_NAME

Default: stage the newest successful push CI artifact from
experiment/pool-gc-telemetry on /mnt/nasik-firefox-build.
--activate  Atomically switch the existing executable path; save the old binary.
--use       Activate a previously staged build or backup without GitHub access.
--run       Select a specific successful push run on the chosen branch.
No running process, service, settings or torrent data is changed.
EOF
}

while (($#)); do
    case "$1" in
        --branch|--run|--dest|--use)
            (($# >= 2)) || die "missing argument for $1"
            case "$1" in
                --branch) branch=$2 ;;
                --run) run=$2 ;;
                --dest) dest=$2 ;;
                --use) use=$2 ;;
            esac
            shift 2 ;;
        --activate) activate=1; shift ;;
        -h|--help) usage; exit 0 ;;
        *) die "unknown argument: $1" ;;
    esac
done
[[ -z "$run" || "$run" =~ ^[0-9]+$ ]] || die 'invalid run ID'
[[ -z "$run" || -z "$use" ]] || die '--run and --use are mutually exclusive'
[[ -d "$dest" ]] || die "mount does not exist: $dest"
dest=$(cd "$dest" && pwd -P)
# Follow the automount before checking the effective filesystem.
# Both NFSv3 and NFSv4 have the same statfs magic (reported as nfs).
# findmnt may list autofs and NFS at the same target, so do not compare
# its unfiltered multi-line output to a single filesystem type.
fstype=$(stat -f -c %T -- "$dest/.") || die "cannot access mount: $dest"
[[ "$fstype" == nfs || "$fstype" == nfs4 ]] || die "not an active NFS filesystem: $dest ($fstype)"
findmnt -rn --mountpoint "$dest" --types nfs,nfs4 -o FSTYPE >/dev/null ||
    die "not an NFS mountpoint: $dest"
store="$dest/.torrserver-builds"
mkdir -p -- "$store"
lock="$store/.deploy.lock"
mkdir -- "$lock" || die "deployment locked: $lock (check for a running deploy before removing a stale lock)"
tmp=
stage=
switchdir=
cleanup() {
    [[ -z "$tmp" ]] || rm -rf -- "$tmp"
    [[ -z "$stage" ]] || rm -rf -- "$stage"
    [[ -z "$switchdir" ]] || rm -rf -- "$switchdir"
    rmdir -- "$lock"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

verify_local() {
    local dir=$1
    [[ -f "$dir/$binary" && -f "$dir/SHA256SUMS" ]] || die "incomplete build: $dir"
    (cd "$dir" && sha256sum --strict -c SHA256SUMS)
    [[ -x "$dir/$binary" ]] || die "not executable: $dir/$binary"
}

if [[ -n "$use" ]]; then
    [[ "$use" =~ ^[A-Za-z0-9][A-Za-z0-9._-]*$ ]] || die 'invalid local build name'
    name=$use
    verify_local "$store/$name"
    activate=1
else
    command -v gh >/dev/null || die 'install GitHub CLI (gh) on the workstation'
    if [[ -z "$run" ]]; then
        run=$(gh run list -R "$repo" --workflow "$workflow" --branch "$branch" \
            --event push --status success --limit 1 --json databaseId \
            --jq '.[0].databaseId // empty')
    fi
    [[ "$run" =~ ^[0-9]+$ ]] || die "no successful push CI run for $branch"
    metadata=$(gh run view "$run" -R "$repo" \
        --json workflowName,headBranch,headSha,conclusion,event,status \
        --jq '[.workflowName,.headBranch,.headSha,.conclusion,.event,.status] | @tsv')
    IFS=$'\t' read -r wf headbranch sha conclusion event status <<< "$metadata"
    [[ "$wf" == 'MyCloud TorrServer CI' && "$headbranch" == "$branch" && \
        "$conclusion" == success && "$event" == push && "$status" == completed && \
        "$sha" =~ ^[0-9a-f]{40}$ ]] || die "run $run is not a successful push CI run on $branch"
    name="$run-$sha"
    printf 'Selected %s %s\nhttps://github.com/%s/actions/runs/%s\n' "$branch" "$sha" "$repo" "$run"
    release="$store/$name"
    if [[ -d "$release" ]]; then
        verify_local "$release"
        grep -Fxq "TorrServer: $sha" "$release/BUILD-INFO.txt" || die 'existing build provenance mismatch'
    else
        tmp=$(mktemp -d)
        gh run download "$run" -R "$repo" --name "$artifact" --dir "$tmp"
        [[ -f "$tmp/$binary" && -f "$tmp/torrstor-arm.test" && \
            -f "$tmp/BUILD-INFO.txt" && -f "$tmp/SHA256SUMS" ]] || die 'incomplete CI artifact'
        # Accept only the two expected entries, before passing paths to sha256sum.
        awk -v bin="$binary" 'NF != 2 || ($2 != bin && $2 != "torrstor-arm.test") { exit 1 }
            $2 == bin { b++ } $2 == "torrstor-arm.test" { t++ }
            END { if (b != 1 || t != 1) exit 1 }' "$tmp/SHA256SUMS" || die 'unexpected checksum manifest'
        (cd "$tmp" && sha256sum --strict -c SHA256SUMS)
        grep -Fxq "TorrServer: $sha" "$tmp/BUILD-INFO.txt" || die 'source SHA mismatch'
        engine=$(sed -n 's/^torrent: //p' "$tmp/BUILD-INFO.txt")
        [[ "$engine" =~ ^[0-9a-f]{40}$ ]] || die 'missing or invalid engine SHA'
        stage=$(mktemp -d "$store/.stage.XXXXXX")
        install -m 755 -- "$tmp/$binary" "$stage/$binary"
        cp -- "$tmp/BUILD-INFO.txt" "$stage/BUILD-INFO.txt"
        awk -v bin="$binary" '$2 == bin' "$tmp/SHA256SUMS" > "$stage/SHA256SUMS"
        verify_local "$stage"
        mv -T -- "$stage" "$release"
        stage=
    fi
fi

release="$store/$name"
printf 'Staged: %s\n' "$release/$binary"
if [[ -f "$release/BUILD-INFO.txt" ]]; then
    grep -E '^(TorrServer|torrent|Maximum GLIBC):' "$release/BUILD-INFO.txt"
fi

if ((activate)); then
    target="$dest/$binary"
    if [[ -e "$target" || -L "$target" ]]; then
        [[ -f "$target" ]] || die "target is not a regular file: $target"
        if cmp -s -- "$target" "$release/$binary"; then
            printf 'Already active: %s\n' "$target"
            exit 0
        fi
        backup=$(mktemp -d "$store/backup.XXXXXXXX")
        cp -pL -- "$target" "$backup/$binary"
        (cd "$backup" && sha256sum "$binary" > SHA256SUMS)
        verify_local "$backup"
        printf 'Rollback: %q --dest %q --use %q\n' "$0" "$dest" "${backup##*/}"
    fi
    # Relative symlink works on the workstation and on the NAS.
    # Rename within the same NFS mount; never overwrite a running ELF in place.
    switchdir=$(mktemp -d "$dest/.ts-activate.XXXXXX")
    ln -s -- ".torrserver-builds/$name/$binary" "$switchdir/$binary"
    mv -Tf -- "$switchdir/$binary" "$target"
    printf 'Activated: %s -> %s\n' "$target" "$(readlink "$target")"
    printf 'Restart TorrServer manually on the NAS; the running process is unchanged.\n'
else
    printf 'To activate this staged build: %q --dest %q --use %q\n' "$0" "$dest" "$name"
fi
