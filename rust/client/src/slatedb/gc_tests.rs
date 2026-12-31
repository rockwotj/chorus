use super::*;
use chorus_fake_gcs::proto::Timestamp;
use slatedb::admin::AdminBuilder;
use slatedb::config::{
    CheckpointOptions, CheckpointScope, GarbageCollectorDirectoryOptions, GarbageCollectorOptions,
};
use slatedb::wal::{WalFileRange, WalGc};
use slatedb::GarbageCollectorBuilder;
use std::collections::{HashMap, HashSet};
use std::ops::Bound;
use std::time::SystemTime;

fn timestamp(time: SystemTime) -> Timestamp {
    let time = time.duration_since(std::time::UNIX_EPOCH).unwrap();
    Timestamp {
        seconds: time.as_secs() as i64,
        nanos: time.subsec_nanos() as i32,
    }
}

async fn manifest(servers: &[RunningFake]) -> HashMap<String, String> {
    let objects = servers[3]
        .service
        .observe_prefix("projects/_/buckets/zone-3", "slatedb-test")
        .await;
    assert_eq!(objects.len(), 1);
    objects[0].metadata.clone()
}

async fn floor(servers: &[RunningFake]) -> u64 {
    manifest(servers).await["chorus.trunc"].parse().unwrap()
}

async fn tail_base(servers: &[RunningFake]) -> u64 {
    manifest(servers).await["chorus.tail_base"].parse().unwrap()
}

async fn names(servers: &[RunningFake], zone: usize) -> HashSet<String> {
    servers[zone]
        .service
        .observe_prefix(
            &format!("projects/_/buckets/zone-{zone}"),
            "slatedb-test/segments/",
        )
        .await
        .into_iter()
        .map(|object| object.name)
        .collect()
}

fn retained(first: u64) -> Vec<WalFileRange> {
    vec![WalFileRange(Bound::Included(first), Bound::Unbounded)]
}

async fn initialize(wal: &ChorusWal, checkpoint: u64) -> WriterInitResult {
    let mut result = unreplayed(wal, checkpoint).await;
    replay(&mut result).await;
    result
}

async fn unreplayed(wal: &ChorusWal, checkpoint: u64) -> WriterInitResult {
    let recovery = wal
        .volume
        .recover(WalSeqNo::record(checkpoint))
        .await
        .unwrap();
    writer_and_replay_with_gc(recovery, wal.config.clone(), wal.gc.clone()).unwrap()
}

async fn seeded(checkpoint: u64) -> (Vec<RunningFake>, ChorusWal, WriterInitResult) {
    seeded_at(checkpoint, Timestamp::default()).await
}

async fn seeded_at(
    checkpoint: u64,
    now: Timestamp,
) -> (Vec<RunningFake>, ChorusWal, WriterInitResult) {
    let (servers, volume) = volume().await;
    for server in &servers {
        server.service.set_clock(now).await;
    }
    let wal = ChorusWal::with_config(
        volume,
        WalEngineConfig {
            max_segment_bytes: 100,
            ..config()
        },
    );
    let mut writer = initialize(&wal, 0).await;
    for seq in 1..=16 {
        writer.wal_writer.append(&[row(seq)]).await.unwrap();
        writer
            .wal_writer
            .flush()
            .await
            .unwrap()
            .completion
            .await
            .unwrap();
    }
    writer.wal_writer.close().await.unwrap();
    let writer = initialize(&wal, checkpoint).await;
    // Also waits behind startup repair/sweeps before taking physical snapshots.
    wal.collect(retained(0), Duration::ZERO, false)
        .await
        .unwrap();
    (servers, wal, writer)
}

#[tokio::test]
async fn gc_retention_can_precede_the_writer_replay_checkpoint() {
    let (servers, wal, mut writer) = seeded(12).await;
    let before = names(&servers, 0).await;
    let old_manifest = manifest(&servers).await;
    wal.collect(retained(6), Duration::ZERO, true)
        .await
        .unwrap();
    assert_eq!(floor(&servers).await, 0);
    assert_eq!(names(&servers, 0).await, before);
    wal.collect(retained(6), Duration::ZERO, false)
        .await
        .unwrap();
    let collected = floor(&servers).await;
    assert!(collected > 0 && collected <= 5, "floor={collected}");
    assert!(names(&servers, 0).await.len() < before.len());
    let new_manifest = manifest(&servers).await;
    assert_eq!(old_manifest["chorus.epoch"], new_manifest["chorus.epoch"]);
    assert_eq!(old_manifest["chorus.owner"], new_manifest["chorus.owner"]);
    // Decoupling replay must not let a later request resurrect deleted history.
    assert!(wal
        .collect(retained(0), Duration::ZERO, false)
        .await
        .is_err());
    assert_eq!(floor(&servers).await, collected);
    writer.wal_writer.append(&[row(17)]).await.unwrap();
    writer
        .wal_writer
        .flush()
        .await
        .unwrap()
        .completion
        .await
        .unwrap();
    writer.wal_writer.close().await.unwrap();
    // The old retained checkpoint still replays, despite opening the previous
    // writer at a newer checkpoint. No physical segment was partially deleted.
    let mut recovered = direct_writer(&wal.volume, 5).await;
    let batches = replay(&mut recovered).await;
    assert_eq!(batches.len(), 12);
    assert_eq!(batches[0].rows, vec![row(6)]);
    assert_eq!(batches.last().unwrap().rows, vec![row(17)]);
    recovered.wal_writer.close().await.unwrap();
}

#[tokio::test]
async fn gc_after_restart_preserves_dry_run() {
    let (servers, wal, mut writer) = seeded(0).await;
    let age = Duration::from_secs(3600);
    let before = names(&servers, 0).await;
    wal.collect(retained(0), age, false).await.unwrap();
    writer.wal_writer.close().await.unwrap();
    // A new initializer discards all process-local GC state.
    let fresh = ChorusWal::with_config(wal.volume.clone(), wal.config.clone());
    let mut writer = initialize(&fresh, 0).await;
    fresh
        .collect(retained(0), Duration::ZERO, false)
        .await
        .unwrap();
    let snapshot = manifest(&servers).await;
    fresh.collect(retained(13), age, true).await.unwrap();
    assert_eq!(manifest(&servers).await, snapshot);
    assert!(before.is_subset(&names(&servers, 0).await));
    // Slow physical deletion must not hold up unrelated write admission.
    use chorus_fake_gcs::Operation;
    servers[0].service.reset_operation_counts().await;
    servers[0]
        .service
        .inject_delay(Operation::Delete, Duration::from_secs(1))
        .await;
    let collecting = fresh.clone();
    let task = tokio::spawn(async move { collecting.collect(retained(13), age, false).await });
    tokio::time::timeout(Duration::from_secs(5), async {
        while servers[0].service.operation_count(Operation::Delete).await == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    tokio::time::timeout(Duration::from_millis(500), async {
        writer.wal_writer.append(&[row(17)]).await.unwrap();
        writer
            .wal_writer
            .flush()
            .await
            .unwrap()
            .completion
            .await
            .unwrap();
    })
    .await
    .expect("physical GC blocked write admission or durability");
    assert!(!task.is_finished());
    task.await.unwrap().unwrap();
    assert!(floor(&servers).await > 0);
    assert!(!before.is_subset(&names(&servers, 0).await));
    writer.wal_writer.close().await.unwrap();
}

#[tokio::test]
async fn gc_ignores_min_age_but_preserves_dry_run() {
    let (servers, wal, mut writer) = seeded_at(0, timestamp(SystemTime::now())).await;
    let age = Duration::from_secs(3600);
    let before = names(&servers, 0).await;
    wal.collect(retained(13), age, true).await.unwrap();
    assert_eq!(floor(&servers).await, 0);
    assert_eq!(names(&servers, 0).await, before);
    wal.collect(retained(13), age, false).await.unwrap();
    assert!(floor(&servers).await > 0);
    assert!(names(&servers, 0).await.len() < before.len());
    writer.wal_writer.close().await.unwrap();
}

#[tokio::test]
async fn gc_leaves_active_tail_and_retries_deletion_on_a_returning_zone() {
    let (servers, wal, mut writer) = seeded(0).await;
    let before = names(&servers, 2).await;
    servers[2].service.set_crashed(true).await;
    wal.collect(retained(13), Duration::ZERO, false)
        .await
        .unwrap();
    assert!(floor(&servers).await > 0);
    let deleted: HashSet<_> = before
        .difference(&names(&servers, 0).await)
        .cloned()
        .collect();
    assert!(!deleted.is_empty());
    assert!(deleted.is_subset(&names(&servers, 2).await));
    servers[2].service.set_crashed(false).await;
    wal.collect(retained(13), Duration::ZERO, false)
        .await
        .unwrap();
    assert!(deleted.is_disjoint(&names(&servers, 2).await));
    // An empty retention set still grants no permission to delete active or
    // speculative objects, only the sealed prefix already present at this pass.
    let active = manifest(&servers).await["chorus.tail_id"].clone();
    wal.collect(vec![], Duration::ZERO, false).await.unwrap();
    assert!(names(&servers, 0)
        .await
        .contains(&format!("slatedb-test/segments/{active}")));
    writer.wal_writer.append(&[row(17)]).await.unwrap();
    writer
        .wal_writer
        .flush()
        .await
        .unwrap()
        .completion
        .await
        .unwrap();
    writer.wal_writer.close().await.unwrap();
    let mut recovered = direct_writer(&wal.volume, 16).await;
    assert_eq!(replay(&mut recovered).await[0].rows, vec![row(17)]);
    recovered.wal_writer.close().await.unwrap();
}

#[tokio::test]
async fn gc_is_available_before_first_append_and_rebinds_after_close() {
    let (servers, volume) = volume().await;
    let wal = ChorusWal::new(volume);
    assert!(matches!(
        wal.collect(retained(0), Duration::ZERO, false).await,
        Err(WalError::Closed)
    ));
    let mut writer = initialize(&wal, 0).await;
    wal.collect(retained(0), Duration::ZERO, false)
        .await
        .unwrap();
    let epoch = manifest(&servers).await["chorus.epoch"].clone();
    writer.wal_writer.close().await.unwrap();
    assert!(matches!(
        wal.collect(retained(0), Duration::ZERO, false).await,
        Err(WalError::Closed)
    ));
    assert_eq!(epoch, manifest(&servers).await["chorus.epoch"]);
    let mut next = initialize(&wal, 0).await;
    wal.collect(retained(0), Duration::ZERO, false)
        .await
        .unwrap();
    next.wal_writer.close().await.unwrap();
}

#[tokio::test]
async fn gc_waits_through_replay_and_collects_on_the_same_call() {
    let (servers, wal, mut old) = seeded(0).await;
    old.wal_writer.close().await.unwrap();
    let mut writer = unreplayed(&wal, 0).await;
    let before = names(&servers, 0).await;
    let mut first = Box::pin(wal.collect(retained(13), Duration::ZERO, false));
    let mut second = Box::pin(wal.collect(retained(13), Duration::ZERO, false));
    assert!(futures::poll!(&mut first).is_pending());
    assert!(futures::poll!(&mut second).is_pending());
    for seq in 1..=16 {
        let batch = writer.replay_iterator.next().await.unwrap().unwrap();
        assert_eq!(batch.rows, vec![row(seq)]);
        assert!(futures::poll!(&mut first).is_pending());
        assert!(futures::poll!(&mut second).is_pending());
    }
    // Consuming the last batch is not enough: the EOF call starts the engine.
    assert_eq!(floor(&servers).await, 0);
    assert_eq!(names(&servers, 0).await, before);
    assert!(writer.replay_iterator.next().await.unwrap().is_none());
    drop(writer.replay_iterator);
    for pending in [first, second] {
        tokio::time::timeout(Duration::from_secs(5), pending)
            .await
            .expect("GC did not resume after replay")
            .unwrap();
    }
    assert!(floor(&servers).await > 0);
    assert!(names(&servers, 0).await.len() < before.len());
    writer.wal_writer.append(&[row(17)]).await.unwrap();
    writer
        .wal_writer
        .flush()
        .await
        .unwrap()
        .completion
        .await
        .unwrap();
    writer.wal_writer.close().await.unwrap();
}

#[tokio::test]
async fn gc_propagates_replay_failure_without_waiting_for_writer_close() {
    let (servers, volume) = volume().await;
    let mut recovery = volume.recover(WalSeqNo::ZERO).await.unwrap();
    assert!(recovery.try_next().await.unwrap().is_none());
    let mut handle = recovery.start(config()).await.unwrap();
    handle
        .enqueue_append(WalSeqNo::ZERO, Bytes::from_static(b"not a SlateDB record"))
        .await
        .unwrap()
        .await
        .unwrap();
    handle.shutdown().await.unwrap();
    let wal = ChorusWal::with_config(volume, config());
    let mut writer = unreplayed(&wal, 0).await;
    let before = names(&servers, 0).await;
    let mut pending = Box::pin(wal.collect(vec![], Duration::ZERO, false));
    assert!(futures::poll!(&mut pending).is_pending());
    let error = writer.replay_iterator.next().await.err().unwrap();
    assert!(matches!(error, WalError::DataError(_)));
    let gc_error = tokio::time::timeout(Duration::from_secs(5), pending)
        .await
        .expect("GC hung after replay failed")
        .unwrap_err();
    assert_eq!(gc_error.to_string(), error.to_string());
    assert!(matches!(gc_error, WalError::DataError(_)));
    assert_eq!(floor(&servers).await, 0);
    assert_eq!(names(&servers, 0).await, before);
    let _ = writer.wal_writer.close().await;
}

#[tokio::test]
async fn gc_propagates_engine_start_failure() {
    let (servers, volume) = volume().await;
    let wal = ChorusWal::with_config(volume, config());
    let mut writer = unreplayed(&wal, 0).await;
    let mut pending = Box::pin(wal.collect(vec![], Duration::ZERO, false));
    assert!(futures::poll!(&mut pending).is_pending());
    // Revoke ownership between replay construction and engine initialization.
    let _newer = wal.volume.recover(WalSeqNo::ZERO).await.unwrap();
    let before = names(&servers, 0).await;
    assert!(matches!(
        writer.replay_iterator.next().await,
        Err(WalError::Fenced)
    ));
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(5), pending)
            .await
            .expect("GC hung after engine startup failed"),
        Err(WalError::Fenced)
    ));
    assert_eq!(floor(&servers).await, 0);
    assert_eq!(names(&servers, 0).await, before);
    let _ = writer.wal_writer.close().await;
}

#[tokio::test]
async fn dropping_old_replay_releases_its_gc_without_affecting_new_startup() {
    let (servers, volume) = volume().await;
    let wal = ChorusWal::with_config(volume, config());
    let mut old = unreplayed(&wal, 0).await;
    let mut old_gc = Box::pin(wal.collect(vec![], Duration::ZERO, false));
    assert!(futures::poll!(&mut old_gc).is_pending());
    let mut new = unreplayed(&wal, 0).await;
    let mut new_gc = Box::pin(wal.collect(vec![], Duration::ZERO, false));
    assert!(futures::poll!(&mut new_gc).is_pending());
    let before = names(&servers, 0).await;
    drop(old.replay_iterator);
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(5), old_gc)
            .await
            .expect("GC hung after replay was dropped"),
        Err(WalError::Closed)
    ));
    assert!(futures::poll!(&mut new_gc).is_pending());
    assert_eq!(names(&servers, 0).await, before);
    assert_eq!(floor(&servers).await, 0);
    old.wal_writer.close().await.unwrap();
    assert!(replay(&mut new).await.is_empty());
    tokio::time::timeout(Duration::from_secs(5), new_gc)
        .await
        .unwrap()
        .unwrap();
    new.wal_writer.close().await.unwrap();
}

#[tokio::test]
async fn cancelling_engine_start_wakes_gc_even_when_replay_is_retained() {
    let (servers, volume) = volume().await;
    let wal = ChorusWal::with_config(volume, config());
    let mut writer = unreplayed(&wal, 0).await;
    for server in &servers[..3] {
        server.service.inject_open_hold().await;
    }
    let mut pending = Box::pin(wal.collect(vec![], Duration::ZERO, false));
    assert!(futures::poll!(&mut pending).is_pending());
    let mut next = writer.replay_iterator.next();
    assert!(tokio::time::timeout(Duration::from_millis(50), &mut next)
        .await
        .is_err());
    assert!(futures::poll!(&mut pending).is_pending());
    drop(next);
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(5), pending)
            .await
            .expect("GC hung after the replay future was cancelled"),
        Err(WalError::Closed)
    ));
    assert!(matches!(
        writer.replay_iterator.next().await,
        Err(WalError::Closed)
    ));
    assert_eq!(floor(&servers).await, 0);
    for server in &servers[..3] {
        server.service.release_open_holds().await;
    }
    writer.wal_writer.close().await.unwrap();
    let mut reopened = initialize(&wal, 0).await;
    wal.collect(retained(0), Duration::ZERO, false)
        .await
        .unwrap();
    reopened.wal_writer.close().await.unwrap();
}

#[tokio::test]
async fn gc_waiter_rechecks_closed_writer_after_replay() {
    let (servers, wal, mut old) = seeded(0).await;
    old.wal_writer.close().await.unwrap();
    let mut writer = unreplayed(&wal, 0).await;
    let mut pending = Box::pin(wal.collect(vec![], Duration::ZERO, false));
    assert!(futures::poll!(&mut pending).is_pending());
    replay(&mut writer).await;
    // The startup result is ready, but GC has not resumed yet.
    writer.wal_writer.close().await.unwrap();
    let before = names(&servers, 0).await;
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(5), pending)
            .await
            .unwrap(),
        Err(WalError::Closed)
    ));
    assert_eq!(floor(&servers).await, 0);
    assert_eq!(names(&servers, 0).await, before);
}

#[tokio::test]
async fn closing_a_fenced_writer_does_not_disconnect_its_successors_gc() {
    let (servers, wal, mut older) = seeded(0).await;
    let mut newer = initialize(&wal, 12).await;
    let _ = older.wal_writer.close().await;
    let epoch = manifest(&servers).await["chorus.epoch"].clone();
    wal.collect(retained(13), Duration::ZERO, false)
        .await
        .unwrap();
    assert!(floor(&servers).await > 0);
    assert_eq!(epoch, manifest(&servers).await["chorus.epoch"]);
    newer.wal_writer.append(&[row(17)]).await.unwrap();
    newer
        .wal_writer
        .flush()
        .await
        .unwrap()
        .completion
        .await
        .unwrap();
    newer.wal_writer.close().await.unwrap();
}

fn gc_options(interval: Option<Duration>) -> GarbageCollectorOptions {
    GarbageCollectorOptions {
        manifest_options: None,
        wal_options: Some(GarbageCollectorDirectoryOptions {
            interval,
            min_age: Duration::ZERO,
            dry_run: false,
        }),
        wal_fence_options: None,
        compacted_options: None,
        compactions_options: None,
        detach_options: None,
        ..GarbageCollectorOptions::default()
    }
}

async fn open_with_gc(
    wal: &ChorusWal,
    store: Arc<dyn ObjectStore>,
    interval: Option<Duration>,
) -> Db {
    let gc = GarbageCollectorBuilder::new("db", store.clone())
        .with_wal_gc(Arc::new(wal.clone()))
        .with_options(gc_options(interval));
    Db::builder("db", store)
        .with_settings(Settings {
            flush_interval: None,
            compactor_options: None,
            garbage_collector_options: None,
            ..Settings::default()
        })
        .with_wal_writer(Box::new(wal.clone()))
        .with_gc_builder(gc)
        .build()
        .await
        .unwrap()
}

async fn put_range(db: &Db, first: u64, end: u64) {
    for index in first..end {
        db.put(format!("key-{index}"), [42; 100])
            .await
            .unwrap()
            .await_durable()
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn slatedb_scheduled_gc_reclaims_storage_while_the_database_keeps_writing() {
    // Bound the entire workflow, not just the GC poll: an admission/maintenance
    // deadlock must fail the test rather than consume the CI job's six hours.
    // This is a liveness guard, not a latency assertion; leave enough headroom
    // for a loaded runner executing the fake-GCS-heavy suite in parallel.
    tokio::time::timeout(Duration::from_secs(120), async {
        let (servers, volume) = volume().await;
        let wal = ChorusWal::with_config(volume.clone(), config());
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let db = open_with_gc(&wal, store.clone(), Some(Duration::from_millis(10))).await;
        put_range(&db, 0, 16).await;
        db.flush_with_options(FlushOptions {
            flush_type: FlushType::MemTable,
        })
        .await
        .unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while floor(&servers).await == 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        put_range(&db, 16, 20).await;
        assert_eq!(
            db.get(b"key-0").await.unwrap(),
            Some(Bytes::from(vec![42; 100]))
        );
        close(&db).await;
        let reopened = open(&volume, store).await;
        for index in 0..20 {
            assert_eq!(
                reopened.get(format!("key-{index}")).await.unwrap(),
                Some(Bytes::from(vec![42; 100]))
            );
        }
        close(&reopened).await;
    })
    .await
    .expect("scheduled GC blocked the database lifecycle");
}

#[tokio::test]
async fn slatedb_gc_respects_an_actual_retained_checkpoint_then_reclaims_it() {
    let (servers, volume) = volume().await;
    let wal = ChorusWal::with_config(volume.clone(), config());
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let db = open_with_gc(&wal, store.clone(), None).await;
    put_range(&db, 0, 8).await;
    let checkpoint = db
        .create_checkpoint(CheckpointScope::Durable, &CheckpointOptions::default())
        .await
        .unwrap();
    let admin = AdminBuilder::new("db", store.clone()).build();
    let checkpoint_manifest = admin
        .read_manifest(Some(checkpoint.manifest_id))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(checkpoint_manifest.replay_after_wal_id(), 0);
    assert!(
        checkpoint_manifest.next_wal_sst_id() > 1,
        "checkpoint must retain WAL records"
    );
    put_range(&db, 8, 16).await;
    db.flush_with_options(FlushOptions {
        flush_type: FlushType::MemTable,
    })
    .await
    .unwrap();
    // Reopen at the newer L0 checkpoint while retaining the old WAL-dependent one.
    close(&db).await;
    let db = open_with_gc(&wal, store.clone(), None).await;
    let collector = GarbageCollectorBuilder::new("db", store)
        .with_wal_gc(Arc::new(wal.clone()))
        .with_options(gc_options(None))
        .build();
    collector.run_gc_once().await;
    assert_eq!(floor(&servers).await, 0);
    admin.delete_checkpoint(checkpoint.id).await.unwrap();
    collector.run_gc_once().await;
    assert!(floor(&servers).await > 0);
    put_range(&db, 16, 17).await;
    close(&db).await;
}

#[tokio::test]
async fn gc_keeps_live_history_bounded_across_more_than_one_directory_of_rotations() {
    let (servers, volume) = volume().await;
    let wal = ChorusWal::with_config(
        volume.clone(),
        WalEngineConfig {
            max_segment_bytes: 100,
            ..config()
        },
    );
    let mut writer = initialize(&wal, 0).await;
    let mut all_objects = HashSet::new();
    for seq in 1..=600 {
        writer.wal_writer.append(&[row(seq)]).await.unwrap();
        writer
            .wal_writer
            .flush()
            .await
            .unwrap()
            .completion
            .await
            .unwrap();
        // Appends no longer wait for a spare segment, so a slow spare lets
        // more records share one segment. Two rows cross the 100-byte
        // target; wait for that rotation to fold so the test produces the
        // same number of segments however fast spares are provisioned.
        tokio::time::timeout(Duration::from_secs(10), async {
            while tail_base(&servers).await + 1 < seq {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("rotation did not keep up with appends");
        if seq % 8 == 0 {
            let current = names(&servers, 0).await;
            all_objects.extend(current);
            wal.collect(retained(seq.saturating_sub(16)), Duration::ZERO, false)
                .await
                .unwrap();
            assert!(names(&servers, 0).await.len() < 30);
        }
    }
    assert!(
        all_objects.len() > 150,
        "exercise more than one manifest directory worth of segments"
    );
    assert!(floor(&servers).await > 550);
    writer.wal_writer.close().await.unwrap();
    let mut recovered = direct_writer(&volume, 584).await;
    let batches = replay(&mut recovered).await;
    assert_eq!(batches.len(), 16);
    assert_eq!(batches[0].rows, vec![row(585)]);
    assert_eq!(batches[15].rows, vec![row(600)]);
    recovered.wal_writer.close().await.unwrap();
}

#[tokio::test]
async fn closing_before_replay_drains_the_tail_without_starting_gc() {
    let (_servers, wal, mut old) = seeded(0).await;
    old.wal_writer.close().await.unwrap();
    let mut writer = unreplayed(&wal, 0).await;
    writer.wal_writer.close().await.unwrap();
    drop(writer.wal_writer);
    let mut ids = Vec::new();
    while let Some(batch) = writer.replay_iterator.next().await.unwrap() {
        ids.push(batch.last_consumed_wal_file_id);
    }
    assert_eq!(ids, (1..=16).collect::<Vec<_>>());
    assert!(writer.replay_iterator.next().await.unwrap().is_none());
    assert!(matches!(
        wal.collect(vec![], Duration::ZERO, false).await,
        Err(WalError::Closed)
    ));
}

#[tokio::test]
async fn db_flush_and_all_checkpoint_publish_durability() {
    let (_servers, volume) = volume().await;
    let db = open(&volume, Arc::new(InMemory::new())).await;
    let first = db.put(b"key", b"first").await.unwrap();
    db.flush().await.unwrap();
    assert_eq!(db.status().durable_seq, first.seqnum());
    let second = db.put(b"key", b"second").await.unwrap();
    db.create_checkpoint(CheckpointScope::All, &CheckpointOptions::default())
        .await
        .unwrap();
    assert_eq!(db.status().durable_seq, second.seqnum());
    close(&db).await;
}
