use super::*;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Corpus {
    format: u32,
    model_sha256: String,
    config_sha256: String,
    traces: Vec<Vec<Step>>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Step {
    command: Command,
    expected: Expected,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Expected {
    new: Value,
    result: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Command {
    op: String,
    id: u64,
    lease: u64,
    first: u64,
    last: u64,
    duration: u64,
    cap: u64,
    target: u64,
    lo: u64,
    hi: u64,
    expected: u64,
    records: u32,
    #[serde(rename = "byteLimit")]
    byte_limit: u64,
}

fn request(id: u64) -> MutationRequestId {
    MutationRequestId::new(
        light_stream_core::PrincipalId::parse("model-trace").unwrap(),
        light_stream_core::MutationSessionId::from_uuid(Uuid::from_u128(u128::from(id))),
        light_stream_core::RequestSequence::new(1),
    )
}

fn lease_id(id: u64) -> ReplayLeaseId {
    replay_lease_id(&request(id)).unwrap()
}

fn result_label(result: &ApplyResult, op: &str) -> &'static str {
    match result {
        ApplyResult::ReplayLease(_) => "lease",
        ApplyResult::Retention(_) => "floor",
        ApplyResult::RetentionStatus(_) => {
            if op == "stale" {
                "stale"
            } else {
                "maintained"
            }
        }
        ApplyResult::Export(ExportApplyResult::Fence(_)) => {
            if op == "fence" {
                "fence"
            } else {
                "unfence"
            }
        }
        ApplyResult::Rejected(DomainError::CursorExpired { .. }) => "expired_cursor",
        ApplyResult::Rejected(DomainError::InvalidRange { .. }) => "range",
        ApplyResult::Rejected(DomainError::ResourceLimit { .. }) => "limit",
        ApplyResult::Rejected(DomainError::ReplayLeaseInactive { .. })
        | ApplyResult::Rejected(DomainError::ReplayLeaseNotFound { .. }) => "inactive",
        ApplyResult::Rejected(DomainError::MutationConflict) => "conflict",
        ApplyResult::Rejected(DomainError::LeaseClockUnavailable) => "clock",
        ApplyResult::Rejected(DomainError::ExportInProgress { .. }) => "fenced",
        other => panic!("unmodeled application result: {other:?}"),
    }
}

fn observe(db: &GroupDb, partition: PartitionKey) -> Value {
    let retention = db
        .get::<PartitionRetentionState>(CF_STATE, &retention_key(partition))
        .unwrap()
        .unwrap_or_default();
    let budget = db
        .get::<LeaseBudget>(CF_STATE, KEY_LEASE_BUDGET)
        .unwrap()
        .unwrap_or_default();
    let clock = db.get::<SafeLeaseClock>(CF_STATE, KEY_LEASE_CLOCK).unwrap();
    let leases = (1..=2)
        .map(|id| {
            match db
                .get::<ReplayLease>(CF_STATE, &replay_lease_id_key(lease_id(id)))
                .unwrap()
            {
                None => json!({"status":"unused","first":0,"last":0,"expires":0,
                           "hard":0,"generation":0,"bytes":0}),
                Some(lease) => json!({
                    "status": match lease.lifecycle() {
                        light_stream_core::ReplayLeaseLifecycle::Active => "active",
                        light_stream_core::ReplayLeaseLifecycle::Released => "released",
                        light_stream_core::ReplayLeaseLifecycle::Expired => "expired",
                    },
                    "first": lease.range().start().get(),
                    "last": lease.range().end().get(),
                    "expires": lease.expires_at().unix_millis(),
                    "hard": lease.hard_expires_at().unix_millis(),
                    "generation": lease.generation().get(),
                    "bytes": lease.protected_bytes().get(),
                }),
            }
        })
        .collect::<Vec<_>>();
    let retained = (0..2)
        .filter(|offset| {
            db.get::<StoredRecord>(CF_STATE, &record_key(partition, *offset))
                .unwrap()
                .is_some()
        })
        .collect::<Vec<_>>();
    json!({
        "floor": retention.logical_floor,
        "cursor": retention.reclaim_cursor,
        "retained": retained,
        "budget": budget.reserved_bytes,
        "count": budget.active_leases,
        "lower": clock.map_or(0, |clock| clock.lower_bound()),
        "upper": clock.map_or(0, |clock| clock.upper_bound()),
        "leases": leases,
        "fenced": db.mutation_fence_state().unwrap().held().is_some(),
        "hint": db.get::<u64>(CF_STATE, &retention_reclaim_hint_key(partition)).unwrap().unwrap_or(2),
    })
}

fn replay(corpus: Corpus, reopen_each_step: bool) {
    assert_eq!(corpus.format, 1);
    assert_eq!(
        corpus.model_sha256,
        format!(
            "{:x}",
            Sha256::digest(include_bytes!(
                "../../../../verification/tla/LeaseCommands.tla"
            ))
        )
    );
    assert_eq!(
        corpus.config_sha256,
        format!(
            "{:x}",
            Sha256::digest(include_bytes!(
                "../../../../verification/tla/LeaseCommands.cfg"
            ))
        )
    );
    assert!(!corpus.traces.is_empty(), "TLC corpus must not be empty");
    for (trace_id, trace) in corpus.traces.into_iter().enumerate() {
        let directory = ProjectTestDir::new("model-trace");
        let (cluster, stream) = ids();
        let identity = GroupIdentity::new(
            cluster,
            GroupId::new(DATA_GROUP_ID).unwrap(),
            GroupKind::Data,
        );
        let partition = PartitionKey::new(stream, PartitionId::new(0));
        let mut handles = Some(
            create_data_store(
                &directory.0,
                identity.clone(),
                DEFAULT_RECEIPT_WINDOW,
                test_budget(),
            )
            .unwrap(),
        );
        let db = &handles.as_ref().unwrap().reader.db;
        apply_test_command(
            db,
            1,
            GroupCommand::BootstrapData {
                spec: BootstrapSpec::new(cluster, stream, StreamName::parse("bootstrap").unwrap()),
            },
        );
        apply_test_command(
            db,
            2,
            GroupCommand::Publish {
                batch: PublishBatch::new(
                    cluster,
                    partition,
                    ProducerRequestId::new(
                        light_stream_core::PrincipalId::parse("model-trace").unwrap(),
                        light_stream_core::ProducerSessionId::from_uuid(Uuid::from_u128(10)),
                        light_stream_core::RequestSequence::new(1),
                    ),
                    vec![vec![17], vec![23, 42]],
                )
                .unwrap(),
            },
        );
        let token = export_token(&export_intent(export_request(100), cluster, [stream]), 1);
        let mut index = 2;
        let mut receipts = HashMap::<u64, (Value, ApplyResult)>::new();
        for (step_id, step) in trace.into_iter().enumerate() {
            let c = step.command;
            if c.op == "restart" {
                drop(handles.take());
                handles = Some(
                    open_data_store(
                        &directory.0,
                        &identity,
                        DEFAULT_RECEIPT_WINDOW,
                        test_budget(),
                    )
                    .unwrap(),
                );
                assert_eq!(step.expected.result, "restart");
            } else {
                let db = &handles.as_ref().unwrap().reader.db;
                let clock = ClockObservation::new(c.lo, c.hi).unwrap();
                let command = match c.op.as_str() {
                    "admit" => GroupCommand::AdmitReplayLease {
                        request: ReplayLeaseRequest::new(
                            request(c.id),
                            cluster,
                            light_stream_core::ReplayRange::new(
                                partition,
                                RecordOffset::new(c.first),
                                RecordOffset::new(c.last),
                            )
                            .unwrap(),
                            light_stream_core::LeaseDuration::from_millis(c.duration).unwrap(),
                            light_stream_core::ByteLimit::new(c.cap).unwrap(),
                        ),
                        clock,
                    },
                    "renew" => GroupCommand::RenewReplayLease {
                        request: LeaseRenewal::new(
                            request(c.id),
                            partition,
                            lease_id(c.lease),
                            light_stream_core::LeaseDuration::from_millis(c.duration).unwrap(),
                        ),
                        clock,
                    },
                    "release" => GroupCommand::ReleaseReplayLease {
                        request: LeaseRelease::new(request(c.id), partition, lease_id(c.lease)),
                        clock,
                    },
                    "floor" => GroupCommand::AdvanceRetention {
                        request: RetentionRequest::new(
                            request(c.id),
                            partition,
                            RecordOffset::new(c.target),
                        ),
                        clock,
                    },
                    "maintain" => GroupCommand::MaintainRetention {
                        partition,
                        expected_cursor: RecordOffset::new(c.expected),
                        max_records: c.records,
                        max_payload_bytes: c.byte_limit,
                        clock,
                    },
                    "fence" => GroupCommand::Export(ExportCommand::AcquireFence { token }),
                    "unfence" => GroupCommand::Export(ExportCommand::ReleaseFence { token }),
                    op => panic!("unknown model command {op}"),
                };
                let stale = c.op == "maintain"
                    && c.expected
                        != db
                            .get::<PartitionRetentionState>(CF_STATE, &retention_key(partition))
                            .unwrap()
                            .unwrap_or_default()
                            .reclaim_cursor;
                index += 1;
                let result = apply_test_command(db, index, command);
                assert_eq!(
                    result_label(&result, if stale { "stale" } else { &c.op }),
                    step.expected.result,
                    "trace {trace_id} step {step_id}: {c:?}, {result:?}"
                );
                if matches!(c.op.as_str(), "admit" | "renew" | "release" | "floor") {
                    let body = json!([c.op, c.lease, c.first, c.last, c.duration, c.cap, c.target]);
                    if let Some((original_body, original_result)) = receipts.get(&c.id) {
                        if original_body == &body {
                            assert_eq!(
                                &result, original_result,
                                "exact receipt replay: trace {trace_id} step {step_id}"
                            );
                        }
                    } else {
                        receipts.insert(c.id, (body, result));
                    }
                }
            }
            if reopen_each_step {
                drop(handles.take());
                handles = Some(
                    open_data_store(
                        &directory.0,
                        &identity,
                        DEFAULT_RECEIPT_WINDOW,
                        test_budget(),
                    )
                    .unwrap(),
                );
            }
            assert_eq!(
                observe(&handles.as_ref().unwrap().reader.db, partition),
                step.expected.new,
                "trace {trace_id} step {step_id}: {c:?}"
            );
        }
    }
}

fn corpus() -> Corpus {
    let bytes = match std::env::var_os("LIGHT_STREAM_TLA_TRACES") {
        Some(path) => fs::read(path).expect("read TLC-generated trace corpus"),
        None => include_bytes!("../../../../verification/tla/lease-traces.json").to_vec(),
    };
    serde_json::from_slice(&bytes).expect("parse TLC trace corpus")
}

#[test]
fn model_trace_matches_storage() {
    replay(corpus(), false);
}

#[test]
fn model_trace_matches_storage_after_every_durable_boundary() {
    replay(corpus(), true);
}
