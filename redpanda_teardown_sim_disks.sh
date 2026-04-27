#!/usr/bin/env bash
# Tears down simulated block devices created by redpanda_setup_sim_disks.sh.
#
# Usage: sudo ./redpanda_teardown_sim_disks.sh
#
# Unmounts /mnt/rp{1,2,3}, removes dm-delay devices, detaches loop devices,
# and optionally removes cgroup entries.  Image files are kept so you can
# re-run setup without re-allocating disk space.

set -euo pipefail

IMG_DIR="${IMG_DIR:-/tmp/rp-sim}"

for node in 1 2 3; do
  MNT="/mnt/rp${node}"
  DEV_NAME="rp${node}"

  # Unmount.
  if mountpoint -q "$MNT" 2>/dev/null; then
    umount "$MNT" && echo "  node${node}: unmounted $MNT"
  fi

  # Remove dm-delay device.
  if dmsetup info "$DEV_NAME" >/dev/null 2>&1; then
    dmsetup remove "$DEV_NAME" && echo "  node${node}: removed /dev/mapper/$DEV_NAME"
  fi

  # Detach loop device.
  LOOP_FILE="$IMG_DIR/node${node}.loop"
  if [[ -f "$LOOP_FILE" ]]; then
    LOOP=$(cat "$LOOP_FILE")
    if losetup "$LOOP" >/dev/null 2>&1; then
      losetup -d "$LOOP" && echo "  node${node}: detached $LOOP"
    fi
    rm -f "$LOOP_FILE"
  fi

  # Clean up cgroup if present.
  CGROUP_FILE="$IMG_DIR/node${node}.cgroup"
  if [[ -f "$CGROUP_FILE" ]]; then
    CGROUP=$(cat "$CGROUP_FILE")
    if [[ -d "$CGROUP" ]]; then
      rmdir "$CGROUP" 2>/dev/null && echo "  node${node}: removed cgroup $CGROUP" || true
    fi
    rm -f "$CGROUP_FILE"
  fi
done

echo ""
echo "==> Teardown complete. Image files kept at $IMG_DIR/node{1,2,3}.img."
echo "    Run 'rm -rf $IMG_DIR' to free disk space."
