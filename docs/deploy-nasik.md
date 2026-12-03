# Deploying a CI build to Nasik

Run the script on the Linux workstation with the existing NFS mount
`/mnt/nasik-firefox-build` (NAS: `/mnt/HD/HD_a2/firefox-build`).
It requires Bash, GNU coreutils, findmnt, and authenticated GitHub CLI
for downloads. No credentials or software are installed on the NAS.

```sh
bash scripts/deploy-nasik.sh
bash scripts/deploy-nasik.sh --activate
bash scripts/deploy-nasik.sh --run 46762784471 --activate
```

The default branch is experiment/pool-gc-telemetry. The script selects the
newest completed successful **push** run of MyCloud TorrServer CI on
that branch, not merely a successful build job. It validates run metadata,
the SHA256SUMS manifest, source commit, and engine SHA in BUILD-INFO.
The executable is staged in a versioned directory on NFS, verified again,
and left there. Downloaded test executables are checked but not deployed.

With --activate it preserves the previous executable in a backup directory
and atomically replaces the canonical executable path with a relative
symlink. It prints a rollback command using --use BACKUP_NAME. The same
option activates any already staged build without GitHub access. It does
not stop or restart a running process, change settings, or delete older
builds. Restart manually using the usual command and unchanged test data.

Use --branch to select another experimental branch. --run selects a specific
successful push run on the chosen branch; manually dispatched runs are
intentionally excluded because their source_sha can differ from headSha.
If an artifact has expired (retention seven days), a new CI run is required
unless the desired build has already been staged. The latest successful
run may be older than the branch head: the selected SHA is always printed.

The NFS mount check prevents accidentally writing to an unmounted local
directory. Concurrent deployments use an atomic mkdir lock. If the
workstation is interrupted by SIGKILL or loses its mount, check for a
running deployment before manually removing a stale .deploy.lock.

The mount guard supports systemd automount: it accesses the directory and
checks the effective filesystem with stat -f, then requires an NFS mount
record at the exact destination. An underlying autofs record is not an
error; an unmounted local directory is still rejected.
