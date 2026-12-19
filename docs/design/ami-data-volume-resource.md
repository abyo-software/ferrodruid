<!-- SPDX-License-Identifier: BUSL-1.1 -->
<!-- Copyright 2026 abyo software 合同会社 (abyo software LLC) -->

# Proposal: the AMI template's data volume as its own resource

Status: proposal for a later release. Not implemented in 1.5.3.

## Problem

In `marketplace/cloudformation/ami.yaml` (1.5.1 to 1.5.3) the data volume is
the `/dev/xvdf` entry of `FerroDruidInstance.BlockDeviceMappings`. Every
update that replaces the instance (a new `FerroDruidAmiId`, `InstanceSubnetId`,
`KeyPairName` or, since 1.5.2, `DataVolumeSnapshotId`) launches
a new instance with a new volume. The old volume is kept (`DeleteOnTermination:
false`) but detached and no longer part of the stack. In 1.5.1 the new volume
is empty, so an AMI update looks like data loss. 1.5.2 adds
`DataVolumeSnapshotId` as a stopgap: the operator snapshots the volume and
passes the snapshot ID with the update
([`docs/marketplace/usage/upgrade.md`](../marketplace/usage/upgrade.md) §2).
That still copies the data on every upgrade, needs a manual step that is easy
to forget, and leaves a detached volume to clean up.

## Proposal

1. A separate `AWS::EC2::Volume` resource `DataVolume`:
   - `AvailabilityZone` must be the AZ of `InstanceSubnetId`. CloudFormation
     cannot read that from a subnet ID passed as a parameter, so this needs a
     new `InstanceAvailabilityZone` parameter (a mismatch then fails at
     attach time, before anything is deleted) or a small custom resource.
   - `Size`, `VolumeType: gp3`, `Iops`, `Encrypted: true`, an optional
     `SnapshotId` (the 1.5.2 parameter keeps its meaning for a new stack).
   - `DeletionPolicy: Retain` and `UpdateReplacePolicy: Retain`, so neither a
     stack delete nor a replacement of the volume deletes data.
   - Tags with the stack name, so the volume can be found.
2. An `AWS::EC2::VolumeAttachment` (`Device: /dev/xvdf`). This is the open
   problem: on an instance replacement CloudFormation normally creates the
   replacement (here the new attachment) before it deletes the old one, and an
   EBS volume cannot be attached to two instances, so a plain attachment would
   fail with the volume still in use. It needs an explicit detach/attach step,
   for example a custom resource that stops the old instance, detaches the
   volume and attaches it to the new one, or a documented manual runbook. Test
   both the order and the time the new instance waits for the volume.
3. The AMI side (first-boot.sh) already waits for a late attachment and fails
   closed when `FERRODRUID_DATA_DEVICE` names a device that does not appear.
   The wait (60 s today) must cover the attachment swap; it should become
   longer when the template names the device, and the root-filesystem
   fallback must never be taken when the template says a data volume will
   come.
4. A marker file written on the data volume at its first format (for example
   `<data-dir>/.ferrodruid-volume-id` with the volume's creation time and the
   FerroDruid version). With the volume as a stack resource the template knows
   whether this is a new stack or an update; it can pass that to first-boot.sh
   (an environment value in user data), which can then refuse to format a blank
   volume on an update instead of starting an empty installation. In 1.5.2 no
   such signal exists, so 1.5.2 only documents the check (see upgrade.md §2.4).

## Migration of existing stacks

Changing the volume from a block-device-mapping entry to a resource is itself
an instance replacement. The path for an existing stack:

1. Snapshot the current data volume (as in upgrade.md §2.1).
2. Update the stack to the new template with that snapshot as the new
   `DataVolume`'s `SnapshotId`, or import the existing (detached) volume into
   the stack with a CloudFormation resource import.
3. Verify, then delete the old volume.

Both paths need a real test from a 1.5.2 stack, like the 1.5.1 → 1.5.2 test
recorded in the 1.5.2 release evidence.

## Not done in 1.5.2, and why

The split changes how every existing stack's volume is managed and needs the
migration above. 1.5.2 is a correctness release; it adds only the optional,
backward-compatible `DataVolumeSnapshotId` parameter, which with no value
leaves a stack exactly as it is.
