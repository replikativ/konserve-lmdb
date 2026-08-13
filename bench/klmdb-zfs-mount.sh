#!/usr/bin/env bash
# Minimal privileged helper for the FS-COW lab. The ONLY operations on this box
# that need root are mount(2) and chowning a fresh mount root -- snapshot/clone/
# destroy are delegated to the user on rpool/klmdb-lab and run WITHOUT this script.
#
# This script can do exactly two things, to exactly one subtree:
#   klmdb-zfs-mount.sh mount   <child>     # zfs mount rpool/klmdb-lab/<child>, then
#                                          #   chown the mount root to the caller
#   klmdb-zfs-mount.sh umount  <child>     # zfs unmount rpool/klmdb-lab/<child>
#
# <child> is a SINGLE path segment starting alphanumeric: [A-Za-z0-9][A-Za-z0-9_-]*
# No slashes, no '..', no '@'. The target is therefore always exactly
# rpool/klmdb-lab/<child> -- it is not possible to name rpool, rpool/ROOT,
# rpool/USERDATA, bpool, a sibling, a snapshot, or a recursive set through this
# script. The chown target is re-derived from ZFS and must sit under /klmdb-lab/,
# and ownership is handed to $SUDO_USER only (never root). Anything else exits
# non-zero and changes nothing.
#
# WHY chown: ZFS mounts land root-owned, so an unprivileged process (konserve-lmdb
# writing its data.mdb) cannot write into a freshly mounted clone/dataset. Handing
# the mount root back to the caller fixes that without widening the surface beyond
# the sandbox. Non-recursive on purpose: the store's own files retain the ownership
# they were written with; only the mount root needs handing back.
#
# Grant it (root-owned, non-writable by you, NOPASSWD for this one path):
#   sudo chown root:root bench/klmdb-zfs-mount.sh
#   sudo chmod 755       bench/klmdb-zfs-mount.sh
#   echo 'christian-weilbach ALL=(root) NOPASSWD: /home/christian-weilbach/Development/konserve-lmdb/bench/klmdb-zfs-mount.sh' | sudo tee /etc/sudoers.d/klmdb-lab
#   sudo chmod 440 /etc/sudoers.d/klmdb-lab
# Or skip sudoers entirely and just run it yourself: sudo bench/klmdb-zfs-mount.sh mount <child>
set -euo pipefail

readonly SANDBOX='rpool/klmdb-lab'          # hard-coded; never an argument
readonly MOUNT_BASE='/klmdb-lab'            # mountpoints must sit under here
readonly op="${1-}" child="${2-}"

case "$op" in mount|umount) ;; *)
  echo "klmdb-zfs-mount: op must be 'mount' or 'umount', got '${op}'" >&2; exit 2 ;;
esac

# A child is one plain segment starting alphanumeric. This regex is the whole
# safety rail: no slash, no '..', no '@', no leading dash.
if [[ ! "$child" =~ ^[A-Za-z0-9][A-Za-z0-9_-]*$ ]]; then
  echo "klmdb-zfs-mount: refusing child '${child}' -- must match ^[A-Za-z0-9][A-Za-z0-9_-]*$" >&2
  exit 2
fi

readonly ds="${SANDBOX}/${child}"
# Belt and suspenders: the composed name must still be exactly sandbox/one-segment.
if [[ "$ds" != "${SANDBOX}/${child}" || "$ds" == "$SANDBOX" ]]; then
  echo "klmdb-zfs-mount: composed target '${ds}' failed the sandbox check" >&2; exit 2
fi

if [[ "$op" == umount ]]; then
  echo "+ zfs unmount ${ds}" >&2; exec zfs unmount "$ds"
fi

# op == mount
echo "+ zfs mount ${ds}" >&2
zfs mount "$ds"

# Hand the mount root back to the caller. Re-derive the mountpoint from ZFS (do
# not trust an argument) and require it under the sandbox mount base.
mp="$(zfs get -H -o value mountpoint "$ds")"
if [[ "$mp" != "${MOUNT_BASE}/"* ]]; then
  echo "klmdb-zfs-mount: refusing to chown mountpoint '${mp}' outside ${MOUNT_BASE}/" >&2
  exit 2
fi
owner="${SUDO_USER:-}"
if [[ -z "$owner" || "$owner" == root ]]; then
  echo "klmdb-zfs-mount: SUDO_USER unset or root; mounted but not chowning" >&2
  exit 2
fi
echo "+ chown ${owner}:${owner} ${mp}" >&2
exec chown "${owner}:${owner}" "$mp"
