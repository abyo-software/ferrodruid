<!-- SPDX-License-Identifier: BUSL-1.1 -->
<!-- Copyright 2026 abyo software 合同会社 (abyo software LLC) -->

# Upgrade Guide

This guide describes how to upgrade a FerroDruid AWS Marketplace deployment
(the AMI, optionally with the CloudFormation template `ami.yaml`, and the
container with the Helm chart on Amazon EKS). Always read the target
version's release notes ([`CHANGELOG.md`](../../../CHANGELOG.md)) before
upgrading. Run one version per deployment; mixed versions are unsupported.
1.5.2 also updated third-party libraries to versions with security fixes;
the CHANGELOG lists them.

This guide and the template are published with each release, at the release
tag (for 1.5.6:
`https://github.com/abyo-software/ferrodruid/blob/v1.5.6/docs/marketplace/usage/upgrade.md`
and
`https://github.com/abyo-software/ferrodruid/blob/v1.5.6/marketplace/cloudformation/ami.yaml`).
Questions: aws-support@abyo.net.

**Which parts apply to you**

| From | To | Read |
|---|---|---|
| 1.5.5 | 1.5.6 | First [upgrade-1.5.6.md](../../upgrade-1.5.6.md): how to check whether batch tasks that overlapped left the wrong rows. The upgrade does not change stored data. Then §2 (AMI) or §4 (Helm). The CloudFormation template is the same as in 1.5.2 to 1.5.5, and the Helm chart differs only in its version and image tag. On the AMI, take a **new** snapshot: the stack may still name the snapshot of your last upgrade (§2.3). |
| 1.5.4 | 1.5.6 | The same steps; you can go directly to 1.5.6. Also read [upgrade-1.5.5.md](../../upgrade-1.5.5.md): how to check whether data from JSON is affected. |
| 1.5.3 | 1.5.6 | The same steps; you can go directly to 1.5.6. Also read [upgrade-1.5.5.md](../../upgrade-1.5.5.md) and [upgrade-1.5.4.md](../../upgrade-1.5.4.md): ingestion specs that can be refused now, and how to check data that earlier versions ingested. |
| 1.5.2 | 1.5.6 | The same steps; you can go directly to 1.5.6. Also read [upgrade-1.5.5.md](../../upgrade-1.5.5.md), [upgrade-1.5.4.md](../../upgrade-1.5.4.md) and the 1.5.3 section of the CHANGELOG. |
| 1.5.1 or earlier | 1.5.6 | The same steps; you can go directly to 1.5.6. Also read [upgrade-1.5.5.md](../../upgrade-1.5.5.md), [upgrade-1.5.4.md](../../upgrade-1.5.4.md) and the 1.5.2 and 1.5.3 sections of the CHANGELOG: in 1.5.2 the AMI boot, the template parameter `DataVolumeSnapshotId` and the Helm chart changed. |
| any version, with data attached or imported from Druid by 1.5.2 or earlier | 1.5.6 | Also §8, after the upgrade. |

Keep the data directory in every case: 1.5.6 uses the same segment files and
metadata database as 1.5.1 to 1.5.5. The steps below were measured with an
upgrade from 1.5.1 to 1.5.2, where noted.

---

## 1. Before you upgrade

1. **Back up** the data directory (`/var/lib/ferrodruid`: the metadata
   database and the segments): an EBS snapshot of the data volume (AMI, §2.1)
   or of the PersistentVolumeClaim's volume (EKS). This is your rollback path.
2. **Read the release notes** for every version between your current and
   target version; note any breaking change or migration step.
3. **Pin the new version by digest**, not just tag, for production.

## 2. EC2 AMI upgrade (CloudFormation stack from `ami.yaml`)

> **Read this before you change `FerroDruidAmiId`.** A stack update that
> changes the AMI **replaces the EC2 instance**, and the new instance gets a
> **new data volume**. With the 1.5.1 template (and with the 1.5.2 to 1.5.6
> template when `DataVolumeSnapshotId` is left empty) that new volume is
> **empty**: FerroDruid starts as a new installation, prints a new
> first-launch admin password and shows none of your datasources. If the stack
> already has a `DataVolumeSnapshotId` from your last upgrade, the new volume
> holds the **old data of that snapshot**. Your data is not deleted: the
> old volume stays in your account, detached. Follow §2.1 to upgrade, and §2.4
> if you have already updated without it.

### What CloudFormation does

Measured on 2026-12-16 (us-east-1, a stack created from the 1.5.1 template
with the 1.5.1-r1 AMI):

- A change set that changes only `FerroDruidAmiId` shows
  `FerroDruidInstance` as **Modify, Replacement: True** (`ImageId`,
  RequiresRecreation `Always`) and the target group as a Modify of its
  `Targets`. Nothing else changes.
- CloudFormation launches the new instance first, points the load balancer at
  it, and terminates the old instance at the end of the update.
- The data volume is the `/dev/xvdf` entry of the instance's
  `BlockDeviceMappings` with `DeleteOnTermination: false`. When the old
  instance is terminated its data volume is **detached and kept** (state
  `available`). It is no longer part of the stack: deleting the stack does not
  delete it either, and it carries no stack tags.
- The new instance's `BlockDeviceMappings` entry creates a new volume. With an
  empty `DataVolumeSnapshotId` it is blank; the AMI formats it and FerroDruid
  starts on it.

The same replacement happens for every update that changes `InstanceSubnetId`,
`KeyPairName` or (since 1.5.2) `DataVolumeSnapshotId`; for the last one the change
set says Replacement `Conditional`, and a test update did replace the
instance. For a `DataVolumeSize` change the change set also says
`Conditional`; it was not tested, and CloudFormation may grow the volume in
place or replace the instance, so treat it as in §2.3. An `InstanceType`
change (change set: `Conditional`) stopped and started the same instance and
kept its volume in a test.

The 1.5.2 template added one optional parameter, **`DataVolumeSnapshotId`**,
and the 1.5.3 to 1.5.6 templates are unchanged from 1.5.2:
the new data volume is created from that EBS snapshot. Empty (the default)
keeps the 1.5.1 behaviour exactly; updating a 1.5.1 stack to the 1.5.2 template
with it empty and the same AMI changes nothing (CloudFormation reports "didn't
contain changes").

### 2.1 Upgrade with a snapshot of the data volume

Downtime starts at step 2 and ends when step 5 passes. Run the commands where
the AWS CLI is configured for the stack's account and region.

1. **Find the instance and its data volume.**

   ```bash
   STACK=ferrodruid                      # your stack name
   NEW_AMI=ami-xxxxxxxxxxxxxxxxx         # the 1.5.6 AMI ID for your region
   OLD_INSTANCE=$(aws cloudformation describe-stacks --stack-name "$STACK" \
     --query "Stacks[0].Outputs[?OutputKey=='InstanceId'].OutputValue" --output text)
   OLD_AMI=$(aws ec2 describe-instances --instance-ids "$OLD_INSTANCE" \
     --query 'Reservations[0].Instances[0].ImageId' --output text)
   OLD_VOL=$(aws ec2 describe-instances --instance-ids "$OLD_INSTANCE" \
     --query "Reservations[0].Instances[0].BlockDeviceMappings[?DeviceName=='/dev/xvdf'].Ebs.VolumeId | [0]" --output text)
   echo "$OLD_INSTANCE $OLD_AMI $OLD_VOL"   # keep these three values
   ```

2. **Stop every client that writes** (ingestion jobs, supervisors, scripts
   that post tasks) and keep them stopped until step 5 passes. During step 4
   the load balancer sends traffic to the new instance as soon as its health
   check passes, before you have checked it; anything written to it is lost if
   you then roll back (§2.2). Then **stop FerroDruid** on the instance (SSM
   Session Manager or SSH) and flush the file system, so the snapshot holds no
   half-written metadata (a stopped process's last writes can still be in the
   page cache):

   ```bash
   sudo systemctl stop ferrodruid
   sudo sync
   ```

3. **Snapshot the data volume** and wait for it to complete:

   ```bash
   SNAP=$(aws ec2 create-snapshot --volume-id "$OLD_VOL" \
     --description "ferrodruid before upgrade to 1.5.6 ($STACK)" \
     --query SnapshotId --output text)
   aws ec2 wait snapshot-completed --snapshot-ids "$SNAP"
   echo "$SNAP"
   ```

   The stack's `DataVolumeSize` must be at least the snapshot's size (the
   size of `$OLD_VOL`); leave it unchanged. (If you make it larger, the new
   volume is larger but its XFS file system keeps the snapshot's size until
   you run `sudo xfs_growfs /var/lib/ferrodruid` on the new instance; the AMI
   does not grow it.)

4. **Update the stack** with the 1.5.6 template, the 1.5.6 AMI and the
   snapshot. Review the change set before you run it: only
   `FerroDruidInstance` (Replacement `True`; `Conditional` when the AMI does
   not change, as in §2.4) and `TargetGroup` may change.

   Download the 1.5.6 template first:

   ```bash
   curl -fsSLo ami.yaml https://raw.githubusercontent.com/abyo-software/ferrodruid/v1.5.6/marketplace/cloudformation/ami.yaml
   ```

   ```bash
   aws cloudformation create-change-set --stack-name "$STACK" \
     --change-set-name upgrade-1-5-6 \
     --template-body file://ami.yaml \
     --capabilities CAPABILITY_IAM \
     --parameters \
       ParameterKey=FerroDruidAmiId,ParameterValue="$NEW_AMI" \
       ParameterKey=DataVolumeSnapshotId,ParameterValue="$SNAP" \
       ParameterKey=InstanceType,UsePreviousValue=true \
       ParameterKey=VpcId,UsePreviousValue=true \
       ParameterKey=SubnetIds,UsePreviousValue=true \
       ParameterKey=InstanceSubnetId,UsePreviousValue=true \
       ParameterKey=KeyPairName,UsePreviousValue=true \
       ParameterKey=SshCidr,UsePreviousValue=true \
       ParameterKey=DataVolumeSize,UsePreviousValue=true \
       ParameterKey=CertificateArn,UsePreviousValue=true \
       ParameterKey=EnableClassicS3DeepStorage,UsePreviousValue=true \
       ParameterKey=S3DeepStorageBucket,UsePreviousValue=true
   aws cloudformation wait change-set-create-complete --stack-name "$STACK" --change-set-name upgrade-1-5-6
   aws cloudformation describe-change-set --stack-name "$STACK" --change-set-name upgrade-1-5-6 \
     --query 'Changes[].ResourceChange.[Action,LogicalResourceId,Replacement]' --output text
   aws cloudformation execute-change-set --stack-name "$STACK" --change-set-name upgrade-1-5-6
   aws cloudformation wait stack-update-complete --stack-name "$STACK"
   ```

5. **Verify** the new instance, then start the writers again:

   ```bash
   NEW_INSTANCE=$(aws cloudformation describe-stacks --stack-name "$STACK" \
     --query "Stacks[0].Outputs[?OutputKey=='InstanceId'].OutputValue" --output text)
   echo "$NEW_INSTANCE"   # must differ from $OLD_INSTANCE
   ```

   On the new instance:

   ```bash
   cat /etc/ferrodruid-version                       # 1.5.6
   sudo journalctl -b -u ferrodruid-firstboot --no-pager | grep firstboot
   # must say "existing xfs filesystem ... NOT reformatting (data preserved)",
   # never "no filesystem on ...; creating xfs"
   sudo journalctl -u ferrodruid --no-pager | grep -c 'FIRST-LAUNCH ADMIN'   # must be 0
   ```

   Through the load balancer, with your existing admin password in
   `PASSWORD` (use `http://` if the stack has no `CertificateArn`, or the DNS
   name of your certificate instead of the ALB name):

   ```bash
   ALB=$(aws cloudformation describe-stacks --stack-name "$STACK" \
     --query "Stacks[0].Outputs[?OutputKey=='AlbDnsName'].OutputValue" --output text)
   curl -fsS -u "admin:$PASSWORD" "https://$ALB/status"
   curl -fsS -u "admin:$PASSWORD" "https://$ALB/druid/coordinator/v1/datasources"   # your datasources
   ```

   Run one query you know the answer to.

6. **Afterwards.** Keep `$SNAP` and `$OLD_VOL` until you are satisfied, then
   delete `$OLD_VOL` (`aws ec2 delete-volume --volume-id "$OLD_VOL"`); it is
   billed while it exists. **Leave `DataVolumeSnapshotId` set** on the stack:
   clearing it later replaces the instance with an empty volume again.

### 2.2 Roll back

- **The update failed** (stack `UPDATE_ROLLBACK_COMPLETE`): CloudFormation
  kept the old instance and its volume. Start FerroDruid on it again with
  `sudo systemctl start ferrodruid`. If the failed new instance was launched,
  it left a volume made from `$SNAP` (never `$OLD_VOL`, which `$SNAP` was taken
  from):

  ```bash
  aws ec2 describe-volumes --filters Name=snapshot-id,Values="$SNAP" Name=status,Values=available \
    --query 'Volumes[].[VolumeId,CreateTime]' --output text
  ```

  If this lists exactly one volume and its `CreateTime` falls within step 4,
  delete it with `aws ec2 delete-volume --volume-id <id>`. If it lists more
  than one, or one created at another time (a volume you made from `$SNAP`
  yourself), delete none of them until you know what each holds.
- **1.5.6 runs but you want the previous version back:** stop the writers,
  then repeat step 4 with `FerroDruidAmiId=$OLD_AMI` and the same
  `DataVolumeSnapshotId=$SNAP`. The instance is replaced again and gets a new
  copy of the pre-upgrade data, as the previous version left it; anything
  written after the upgrade is not in it. Keep the 1.5.6 template: it works
  with the previous AMI too (the same template was tested with 1.5.1-r1). The
  1.5.1 AMI still has the reboot problem that 1.5.2 fixed, and 1.5.2 and
  earlier still give the wrong results that 1.5.3 fixes, and 1.5.3 and earlier
  still remove data when they overwrite. 1.5.4 and earlier still store some JSON
  numbers slightly wrong. 1.5.5 and earlier can let an earlier batch task undo a
  later one, if both run at the same time.

### 2.3 Every later update that replaces the instance

This means every later AMI upgrade, and any change of `InstanceSubnetId` or
`KeyPairName`. Take a new snapshot (steps 1-3) and pass **its** ID in step 4.
To change `DataVolumeSize` (only larger), do the same, with the new size in
step 4: the new snapshot ID makes the outcome certain (a new instance with a
volume of the new size made from the snapshot), whatever CloudFormation would
do with the size alone. Then run `sudo xfs_growfs /var/lib/ferrodruid` on the
new instance; the AMI does not grow the file system. An update that keeps the ID already on the stack brings
back the data from that older snapshot; the current volume is kept detached,
as above, so nothing is lost, but you would have to repeat the update with a
new snapshot of it. Updates that do not replace the instance (for example
`InstanceType`, `SshCidr`, `CertificateArn`) keep the volume and need no
snapshot.

### 2.4 Already updated, and FerroDruid shows an empty installation

If you changed `FerroDruidAmiId` (or another replacing parameter) without a
snapshot, the instance now runs on a new, empty volume: the first-boot journal
says `no filesystem on ...; creating xfs`, the FerroDruid journal has a
`FIRST-LAUNCH ADMIN` banner, your password is refused and no datasources are
listed. **Your old volume is retained**, detached, with your data (see "What
CloudFormation does"). It is gone only if somebody deleted it; then restore
from your last snapshot or backup instead.

1. **Note the instance and the empty volume** it runs on now (set `STACK` as
   in §2.1 step 1). These IDs are read from the instance, so they are exact:

   ```bash
   CUR_INSTANCE=$(aws cloudformation describe-stacks --stack-name "$STACK" \
     --query "Stacks[0].Outputs[?OutputKey=='InstanceId'].OutputValue" --output text)
   EMPTY_VOL=$(aws ec2 describe-instances --instance-ids "$CUR_INSTANCE" \
     --query "Reservations[0].Instances[0].BlockDeviceMappings[?DeviceName=='/dev/xvdf'].Ebs.VolumeId | [0]" --output text)
   SIZE=$(aws ec2 describe-volumes --volume-ids "$EMPTY_VOL" --query 'Volumes[0].Size' --output text)
   NEW_AMI=$(aws ec2 describe-instances --instance-ids "$CUR_INSTANCE" \
     --query 'Reservations[0].Instances[0].ImageId' --output text)   # or the AMI ID you want
   echo "$CUR_INSTANCE $EMPTY_VOL $SIZE $NEW_AMI"
   ```

   `SIZE` is the old volume's size too, unless the bad update also changed
   `DataVolumeSize`; then use the earlier value.

2. **Find the old volume.** Nothing in AWS records which volume the previous
   instance had once it is terminated (the volume has no tags, and CloudTrail's
   `RunInstances` event does not name it). List the candidates and the stack
   events:

   ```bash
   aws cloudformation describe-stack-events --stack-name "$STACK" \
     --query "StackEvents[?LogicalResourceId=='FerroDruidInstance'].[Timestamp,ResourceStatus,PhysicalResourceId]" --output text
   aws ec2 describe-volumes --filters Name=status,Values=available Name=size,Values="$SIZE" \
     --query 'Volumes[?!Tags].[VolumeId,AvailabilityZone,CreateTime,Encrypted]' --output text
   ```

   The list covers every Availability Zone: if the bad update moved the
   instance to a subnet in another zone, the old volume is still in the old
   one (the snapshot in step 4 works in any zone of the region). The previous
   instance is the `PhysicalResourceId` that has a `DELETE_COMPLETE` event.
   Its data volume is encrypted and its `CreateTime`
   is within seconds of the first event that names that instance
   (`CREATE_IN_PROGRESS` for the instance the stack was created with,
   `UPDATE_IN_PROGRESS` for one that an earlier update created; in a test
   01:25:31.9 and 01:25:32.5). If exactly one volume fits, set `OLD_VOL` to its
   ID. If none or more than one fits, do not guess: try each candidate in turn
   with steps 4 and 5. Nothing is deleted before step 6, and a wrong volume
   fails the check in step 5 (your password is refused and your datasources
   are missing).

3. **Stop the writers and FerroDruid on the current instance**, as in §2.1
   step 2. Anything written to the empty installation since the bad update is
   not carried over; export it first if you need it.

4. **Snapshot the old volume** (§2.1 step 3, with `OLD_VOL`), and **update the
   stack** (§2.1 step 4) with the 1.5.6 template, the AMI the stack should run
   (`NEW_AMI` from step 1) and `DataVolumeSnapshotId=$SNAP`.
   The instance is replaced once more, this time with your data.

5. **Verify** as in §2.1 step 5.

6. **Clean up.** Delete the empty volume, by the ID you read in step 1 (it is
   `available` now):

   ```bash
   aws ec2 delete-volume --volume-id "$EMPTY_VOL"
   ```

   Delete `OLD_VOL` later, once you no longer need it as a fallback.

FerroDruid cannot tell on its own that a blank volume should have held data: a
blank volume is also what every new stack starts with, so FerroDruid does not
warn about it. The two journal lines above are the check.

### 2.5 Not from the template

For an instance that you launched yourself (not from `ami.yaml`): stop
FerroDruid and the instance, snapshot the data volume (as in §2.1 step 3), and
launch the 1.5.6 AMI with the data volume **in the launch request**, created
from that snapshot, so that it is there when the first boot looks for it:

```bash
aws ec2 run-instances --image-id "$NEW_AMI" --instance-type c7g.xlarge \
  --subnet-id subnet-xxxxxxxx --security-group-ids sg-xxxxxxxx \
  --block-device-mappings "DeviceName=/dev/sdf,Ebs={SnapshotId=$SNAP,VolumeType=gp3,Encrypted=true,DeleteOnTermination=false}"
```

A volume attached after launch is used only if it appears within 60 seconds
of the first boot. Later than that, the first boot runs FerroDruid on the
root disk, records that in `/etc/ferrodruid/data-on-root-filesystem`, and
ignores volumes attached afterwards (the journal says "not mounting"). To
switch such an instance to the attached volume at `/dev/sdf`:

```bash
sudo systemctl stop ferrodruid
sudo rm /etc/ferrodruid/data-on-root-filesystem
sudo mv /var/lib/ferrodruid /var/lib/ferrodruid.root-disk   # the new, empty installation; delete it later
sudo systemctl restart ferrodruid-firstboot
sudo systemctl start ferrodruid
sudo journalctl -b -u ferrodruid-firstboot --no-pager | grep firstboot   # "existing xfs filesystem ... NOT reformatting"
```

The AMI never reformats a volume that has a filesystem.

The plan to make the data volume a separate stack resource, so that an AMI
update keeps the same volume, is in
[`docs/design/ami-data-volume-resource.md`](../../design/ami-data-volume-resource.md).


## 3. Fargate

The current Marketplace listings do not include a Fargate deployment, and
this guide does not cover one. A Fargate task's storage is ephemeral: a task
replacement starts with an empty data directory unless the data lives on
durable storage.

## 4. EKS (Helm) upgrade

Marketplace chart (replace `RELEASE` and `NAMESPACE` with yours):

```bash
aws ecr get-login-password --region us-east-1 | \
  helm registry login --username AWS --password-stdin 709825985650.dkr.ecr.us-east-1.amazonaws.com
helm upgrade RELEASE oci://709825985650.dkr.ecr.us-east-1.amazonaws.com/abyo-software/ferrodruid-helm \
  --version 1.5.6 --namespace NAMESPACE \
  --reset-then-reuse-values
kubectl --namespace NAMESPACE rollout status deployment -l app.kubernetes.io/instance=RELEASE
```

`--reset-then-reuse-values` (Helm 3.14 or later) keeps your earlier settings
and also takes the new chart's defaults; plain `--reuse-values` would skip
defaults added in the new chart. If you set `image.tag` yourself, also pass
`--set image.tag=1.5.6`. Upgrade in place: with charts before 1.5.2,
`helm uninstall` deletes the PVC and, with the usual reclaim policy `Delete`, its volume. The PVC persists across the
rollout; from 1.5.2 the chart uses the `Recreate` strategy, so the old pod
stops before the new one starts (a short outage). Measured on Amazon EKS
1.35 on 2026-12-16, 1.5.1 chart to 1.5.2 chart with this command: same PVC
and EBS volume, the admin password and the datasources kept, no new
first-launch password, the PVC annotated `helm.sh/resource-policy: keep`, and
the new pod Ready about 13 s after the old one stopped. The chart's fail-closed guards still
apply — do not switch to an unsupported topology during upgrade.

## 5. Metadata-schema migrations

- Schema migrations run automatically on first boot of the new version
  where required. **Watch the startup logs** and confirm
  `/status/health` returns ready before sending traffic.
- For external Postgres/MySQL metadata, ensure the DB user has the
  privileges to apply migrations.
- If a release note flags a **manual** migration step, perform it in the
  documented order; do not skip versions across a breaking migration
  unless the notes say it is safe.

## 6. Rollback

1. Stop the new version.
2. Restore the pre-upgrade backup (for the AMI with the template, see §2.2).
3. Relaunch the **previous** version pointing at the restored data.
4. Verify `/status/health` and a representative query.

> Rolling **backward** across a forward-only metadata migration requires
> restoring the pre-upgrade backup — the migrated schema may not be
> readable by the older binary. This is why step 1 of every upgrade is a
> verified backup.

## 7. Post-upgrade verification

```bash
curl -fsS "https://<endpoint>/status/health"
curl -fsS "https://<endpoint>/status"          # confirm reported version
curl -fsS -X POST "https://<endpoint>/druid/v2/sql" \
  -H 'content-type: application/json' -d '{"query":"SELECT 1"}'
```

Confirm metrics still flow (`/metrics`) and that your dashboards
(e.g. Superset) reconnect.

## 8. Data migrated from Apache Druid by 1.5.2 or earlier

This section applies only if you used `ferrodruid-migrate attach` or
`ferrodruid-migrate import-druid-metadata`. Data that FerroDruid ingested
itself is not affected.

- **No action is needed for replaced versions.** 1.5.2 and earlier also served
  the rows of versions that Druid had replaced. From its first start 1.5.3 or later
  serves only the newest version of each interval that is in the store. The
  log has one line for each segment that is not loaded
  (`overshadowed by a newer version`). Your row counts can therefore become
  smaller after the upgrade; that is the fix.
- **Check the rest.** 1.5.3 and later still serve rows that Druid had dropped or
  deleted when you ran `attach`, an older version whose replacement was not
  attached, a version with missing partitions, and a column that has different
  types in different segments. Nothing in the store marks this data. Compare
  the row count per day of every attached data source with Druid:

  ```sql
  SELECT TIME_FLOOR(__time, 'P1D') AS d, COUNT(*) AS c FROM "<ds>" GROUP BY 1
  ```

- **If the counts differ, or you cannot compare:** remove the data source's
  rows from FerroDruid and migrate it again with the 1.5.6 tool. Disabling the
  data source with `DELETE` is not enough. The steps, with a dry run that first
  shows whether 1.5.6 accepts the data source (and names a column with two
  types), are in
  [`known-limitations.md`](../../known-limitations.md), CL-C6, "Remove a data
  source before migrating it again". Back up the data directory first. On the
  AMI it is `/var/lib/ferrodruid`, and its files belong to the user
  `ferrodruid`; run the tool as that user. The steps were tried on a Linux
  host, not on the AMI or in the container. Questions: aws-support@abyo.net.
- **Migration scripts need changes:** `attach` now requires
  `--druid-segments`, `--force` is refused, and the exit code is non-zero when
  a data source was not migrated (CHANGELOG 1.5.3, "Changed").
