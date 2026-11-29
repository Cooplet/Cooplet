use cooplet_protocol::*;
use serde_json::{Value, json};

type TestResult = Result<(), Box<dyn std::error::Error>>;
const OP: &str = "op_00000000000000000000000000";
const PART: &str = "part_00000000000000000000000000";
const THREAD: &str = "thr_00000000000000000000000000";

fn strict_round_trip<P: BridgePayload + PartialEq + std::fmt::Debug>(value: Value) -> TestResult {
    let payload: P = serde_json::from_value(value)?;
    let direct_bytes = BridgeFrame::encode_json(3, &payload)?;
    assert_eq!(
        BridgeFrame::from_json(&direct_bytes)?.decode_payload::<P>()?,
        payload
    );
    let mut frame = BridgeFrame::encode(3, &payload)?;
    assert_eq!(
        BridgeFrame::from_json(&frame.to_json()?)?.decode_payload::<P>()?,
        payload
    );
    let mut with_unknown = serde_json::to_value(&frame)?;
    with_unknown["extra"] = json!(1);
    assert!(serde_json::from_value::<BridgeFrame>(with_unknown).is_err());
    frame.payload["extra"] = json!(1);
    assert!(frame.decode_payload::<P>().is_err());
    frame.v = 2;
    assert!(matches!(
        frame.decode_payload::<P>(),
        Err(ProtocolError::BridgeVersion(2))
    ));
    frame.v = 1;
    frame.kind = if P::KIND == FrameKind::HelloAck {
        FrameKind::NodeEvent
    } else {
        FrameKind::HelloAck
    };
    assert!(matches!(
        frame.decode_payload::<P>(),
        Err(ProtocolError::BridgeKind { .. })
    ));
    Ok(())
}

fn empty_roster() -> Value {
    json!({"chunk_index":0,"is_final":true,"participants":[],"templates":[],"workflows":[],
        "unresolved_thread_fences":[],"resolved_op_receipts":[]})
}

#[test]
fn bridge_payloads_are_strict() -> TestResult {
    strict_round_trip::<HelloAckPayload>(json!({
        "hub_id":"hub_00000000000000000000000000","node_id":"node_00000000000000000000000000",
        "max_inflight_commands":8,"max_inflight_threads":16,"pending_op_ids":[]
    }))?;
    strict_round_trip::<CommandReqPayload>(json!({
        "op_id":OP,"actor_id":"operator:alfa","admission_budget_ms":100,"delivery_mode":"direct_now",
        "command":{"type":"stop_agent","participant_id":PART}
    }))?;
    strict_round_trip::<CommandResPayload>(json!({"op_id":OP,"outcome":"unknown"}))?;
    strict_round_trip::<ThreadDeliverPayload>(json!({
        "delivery_generation":1,"delivery_id":OP,"thread_id":THREAD,"member_id":PART,
        "from_seq":6,"to_seq":10,"truncated_earlier":true,
        "posts":[{"seq":10,"post_id":"msg_00000000000000000000000000","author_actor_id":"operator",
            "author_kind":"human","author_handle":"operator","body":"hi","created_at_ms":0}],
        "delivery_mode":"queue_until_idle","admission_budget_ms":100
    }))?;
    strict_round_trip::<ThreadAckPayload>(json!({
        "delivery_generation":1,"delivery_id":OP,"thread_id":THREAD,"member_id":PART,
        "acked_seq":10,"outcome":"delivered"
    }))?;
    strict_round_trip::<RosterSyncPayload>(empty_roster())?;
    strict_round_trip::<RosterReadyPayload>(json!({}))?;
    strict_round_trip::<NodeRequestPayload>(json!({
        "request_id":OP,"caller":{"type":"participant","participant_id":PART},
        "operation":{"type":"thread_get","thread_id":THREAD}
    }))?;
    strict_round_trip::<NodeRequestPayload>(json!({
        "request_id":OP,"caller":{"type":"workflow_run","run_id":"run_00000000000000000000000000","attempt_generation":1,"origin":null},
        "operation":{"type":"workflow_attest"}
    }))?;
    strict_round_trip::<NodeResponsePayload>(json!({
        "request_id":OP,"outcome":{"type":"result","result":{
            "type":"thread_wait","body":{"status":"waiting","head_seq":7}
        }}
    }))?;
    strict_round_trip::<NodeEventPayload>(json!({
        "type":"participant_state_changed","participant_id":PART,"state":"awaiting_approval",
        "approval_id":"a1","action_hint":"review","summary":"Read file","wait_kind":"permission",
        "can_respond_remotely":true
    }))?;
    strict_round_trip::<NodeEventPayload>(json!({
        "type":"workflow_participant_retired","participant_id":PART,"generation":1
    }))?;
    strict_round_trip::<WorkflowAnswerHintPayload>(json!({
        "question_id":"msg_00000000000000000000000000"
    }))?;
    let unknown = json!({
        "op_id":OP,"actor_id":"operator:alfa","admission_budget_ms":100,"delivery_mode":"direct_now",
        "command":{"type":"stop_agent","participant_id":PART,"extra":1}
    });
    assert!(serde_json::from_value::<CommandReqPayload>(unknown).is_err());
    Ok(())
}

#[test]
fn roster_and_hello_require_complete_accounting() -> TestResult {
    let minimal = empty_roster();
    for field in [
        "chunk_index",
        "is_final",
        "participants",
        "templates",
        "workflows",
        "unresolved_thread_fences",
        "resolved_op_receipts",
    ] {
        let mut broken = minimal.clone();
        broken.as_object_mut().ok_or("roster object")?.remove(field);
        assert!(
            serde_json::from_value::<RosterSyncPayload>(broken).is_err(),
            "{field}"
        );
    }
    let mut hello = json!({
        "hub_id":"hub_00000000000000000000000000","node_id":"node_00000000000000000000000000",
        "max_inflight_commands":8,"max_inflight_threads":16
    });
    assert!(serde_json::from_value::<HelloAckPayload>(hello.clone()).is_err());
    hello["pending_op_ids"] = json!([]);
    let mut hello: HelloAckPayload = serde_json::from_value(hello)?;
    let frame = BridgeFrame::encode(1, &hello)?;
    assert_eq!(frame.payload["pending_op_ids"], json!([]));
    hello.pending_op_ids = (0..MAX_PENDING_OP_IDS)
        .map(|n| OperationId::from_parts(n as u64, [0; 10]))
        .collect::<Result<_, _>>()?;
    BridgeFrame::encode(1, &hello)?;
    hello
        .pending_op_ids
        .push(OperationId::from_parts(MAX_PENDING_OP_IDS as u64, [0; 10])?);
    assert!(BridgeFrame::encode(1, &hello).is_err());
    hello.pending_op_ids = vec![hello.pending_op_ids[0].clone(); 2];
    assert!(BridgeFrame::encode(1, &hello).is_err());
    Ok(())
}

#[test]
fn roster_chunks_measure_real_bytes_with_the_envelope() -> TestResult {
    let mut roster: RosterSyncPayload = serde_json::from_value(empty_roster())?;
    for index in 0..80 {
        roster.workflows.push(WorkflowSummary {
            workflow_name: format!("workflow-{index}"),
            title: None,
            description: Some(String::new()),
        });
    }
    let empty_bytes = BridgeFrame::encode(16, &roster)?.to_json()?.len();
    let fill_bytes = MAX_WS_FRAME_BYTES - empty_bytes;
    let count = roster.workflows.len();
    for (index, workflow) in roster.workflows.iter_mut().enumerate() {
        let remainder = usize::from(index < fill_bytes % count);
        workflow.description = Some("a".repeat(fill_bytes / count + remainder));
    }
    let at_limit = BridgeFrame::encode(16, &roster)?.to_json()?;
    assert_eq!(at_limit.len(), 262_144);
    BridgeFrame::from_json(&at_limit)?;
    let mut over_limit = at_limit;
    over_limit.push(b' ');
    assert!(matches!(
        BridgeFrame::from_json(&over_limit),
        Err(ProtocolError::BridgeFrameTooLarge { .. })
    ));
    roster.workflows[0]
        .description
        .as_mut()
        .ok_or("description")?
        .push('é');
    assert!(matches!(
        BridgeFrame::encode(16, &roster),
        Err(ProtocolError::BridgeFrameTooLarge { .. })
    ));

    roster.workflows.clear();
    let receipt = CommandResPayload {
        op_id: OP.parse()?,
        outcome: CommandOutcome::Succeeded,
        resource_id: None,
        result: Some(json!("a".repeat(56 * 1024))),
        error: None,
    };
    roster.resolved_op_receipts = vec![receipt; 5];
    assert!(BridgeFrame::encode(16, &roster).is_err());
    let fifth = roster.resolved_op_receipts.pop().ok_or("fifth receipt")?;
    roster.is_final = false;
    let first = BridgeFrame::encode(16, &roster)?.to_json()?;
    roster.resolved_op_receipts = vec![fifth];
    roster.chunk_index = 1;
    roster.is_final = true;
    let second = BridgeFrame::encode(16, &roster)?.to_json()?;
    assert!(first.len() + second.len() < MAX_ROSTER_BYTES);
    assert_eq!(MAX_ROSTER_BYTES / MAX_WS_FRAME_BYTES, 32);
    roster.chunk_index = MAX_ROSTER_FRAMES - 1;
    BridgeFrame::encode(16, &roster)?;
    roster.is_final = false;
    assert!(BridgeFrame::encode(16, &roster).is_err());
    roster.chunk_index = MAX_ROSTER_FRAMES;
    roster.is_final = true;
    assert!(BridgeFrame::encode(16, &roster).is_err());
    Ok(())
}

#[test]
fn event_stream_forms_and_consumer_approval_contract() -> TestResult {
    assert_eq!(EventKind::ALL.len(), 24);
    for kind in EventKind::ALL {
        assert_eq!(kind.as_str().parse::<EventKind>()?, *kind);
        assert_eq!(serde_json::to_value(kind)?, kind.as_str());
    }
    for valid in [
        r#"{"type":"ping"}"#,
        r#"{"type":"resync_required","oldest_available_seq":2,"latest_seq":5,"reason":"expired"}"#,
    ] {
        let frame: EventStreamFrame = serde_json::from_str(valid)?;
        assert_eq!(
            serde_json::to_value(frame)?,
            serde_json::from_str::<Value>(valid)?
        );
        let mut invalid: Value = serde_json::from_str(valid)?;
        invalid["extra"] = json!(1);
        assert!(serde_json::from_value::<EventStreamFrame>(invalid).is_err());
    }
    let mut envelope = json!({
        "seq":1,"event_id":"evt_00000000000000000000000000","source_kind":"node",
        "source_id":"node_00000000000000000000000000","kind":"participant.awaiting_approval",
        "aggregate_type":"participant","aggregate_id":PART,"actor_id":null,"created_at_ms":0,
        "payload":{"node_id":"node_00000000000000000000000000","participant_id":PART,"name":"agent",
            "state":"awaiting_approval","intake_state":"awaiting_approval","approval_id":"a1",
            "wait_kind":"permission","can_respond_remotely":true}
    });
    for kind in ["participant.awaiting_approval", "participant.state_changed"] {
        envelope["kind"] = json!(kind);
        for remote in [true, false] {
            envelope["payload"]["can_respond_remotely"] = json!(remote);
            let frame = json!({"type":"event","event":envelope});
            let decoded: EventStreamFrame = serde_json::from_value(frame.clone())?;
            let EventStreamFrame::Event { event } = &decoded else {
                return Err("expected event".into());
            };
            event.validate()?;
            assert_eq!(serde_json::to_value(decoded)?, frame);
        }
        for remote in [json!(null), json!("false")] {
            envelope["payload"]["can_respond_remotely"] = remote;
            assert!(
                serde_json::from_value::<EventEnvelope>(envelope.clone())?
                    .validate()
                    .is_err()
            );
        }
        envelope["payload"]
            .as_object_mut()
            .ok_or("payload object")?
            .remove("can_respond_remotely");
        assert!(
            serde_json::from_value::<EventEnvelope>(envelope.clone())?
                .validate()
                .is_err()
        );
        envelope["payload"]["can_respond_remotely"] = json!(true);
        let mut invalid = envelope.clone();
        invalid["payload"]["approval_id"] = json!(" ");
        assert!(
            serde_json::from_value::<EventEnvelope>(invalid)?
                .validate()
                .is_err()
        );
    }

    envelope["kind"] = json!("question.answered");
    envelope["aggregate_type"] = json!("message");
    envelope["payload"] = json!({
        "question_message_id":"msg_00000000000000000000000000",
        "answer_message_id":"msg_00000000000000000000000001",
        "answered_by":"participant","answer":{"selected_option_ids":["a"]}
    });
    serde_json::from_value::<EventEnvelope>(envelope.clone())?.validate()?;
    envelope["payload"]
        .as_object_mut()
        .ok_or("payload object")?
        .remove("question_message_id");
    assert!(
        serde_json::from_value::<EventEnvelope>(envelope.clone())?
            .validate()
            .is_err()
    );
    envelope["payload"] = Value::Null;
    assert!(
        serde_json::from_value::<EventEnvelope>(envelope)?
            .validate()
            .is_err()
    );
    Ok(())
}

#[test]
fn roster_and_node_event_reject_ambiguous_approval() -> TestResult {
    let mut payload = json!({
        "type":"participant_state_changed","participant_id":PART,"state":"awaiting_approval",
        "approval_id":"a1","can_respond_remotely":false
    });
    let event: NodeEventPayload = serde_json::from_value(payload.clone())?;
    BridgeFrame::encode(9, &event)?;
    payload["can_respond_remotely"] = json!(true);
    payload["approval_id"] = json!(" ");
    assert!(
        BridgeFrame::encode(
            9,
            &serde_json::from_value::<NodeEventPayload>(payload.clone())?
        )
        .is_err()
    );
    payload["approval"] = json!({"approval_id":"a1"});
    assert!(serde_json::from_value::<NodeEventPayload>(payload).is_err());

    let mut value = empty_roster();
    value["participants"] = json!([{"participant_id":PART,"kind":"agent","name":"agent",
        "state":"awaiting_approval","approval_id":"a1","can_respond_remotely":false}]);
    let frame = BridgeFrame::encode(
        9,
        &serde_json::from_value::<RosterSyncPayload>(value.clone())?,
    )?;
    frame.decode_payload::<RosterSyncPayload>()?;
    value["participants"][0]["can_respond_remotely"] = Value::Null;
    assert!(BridgeFrame::encode(9, &serde_json::from_value::<RosterSyncPayload>(value)?).is_err());
    Ok(())
}

#[test]
fn reconnect_wire_preserves_receipt_and_injection_fence_after_lost_ack() -> TestResult {
    // A response and a thread acknowledgment have been lost. The next
    // epoch carries a targeted operation query and durable thread evidence.
    let hello = BridgeFrame::from_json(
        br#"{
        "v":1,"epoch":12,"kind":"hello_ack","payload":{
            "hub_id":"hub_00000000000000000000000000","node_id":"node_00000000000000000000000000",
            "max_inflight_commands":8,"max_inflight_threads":8,
            "pending_op_ids":["op_00000000000000000000000000"]
        }
    }"#,
    )?;
    let roster = BridgeFrame::from_json(
        br#"{
        "v":1,"epoch":12,"kind":"roster_sync","payload":{
            "chunk_index":0,"is_final":true,"participants":[],"templates":[],"workflows":[],
            "unresolved_thread_fences":[{
                "thread_id":"thr_00000000000000000000000000",
                "participant_id":"part_00000000000000000000000000","delivery_generation":2,
                "highest_dispatched_seq":10
            }],
            "resolved_op_receipts":[{
                "op_id":"op_00000000000000000000000000","outcome":"succeeded",
                "resource_id":"run_00000000000000000000000001","result":{"stored":true}
            }]
        }
    }"#,
    )?;
    assert_eq!(hello.epoch, roster.epoch);
    let hello = hello.decode_payload::<HelloAckPayload>()?;
    let roster = roster.decode_payload::<RosterSyncPayload>()?;
    let result = roster
        .resolved_op_receipts
        .first()
        .ok_or("missing receipt")?;
    assert_eq!(
        hello.pending_op_ids.as_slice(),
        std::slice::from_ref(&result.op_id)
    );
    assert_eq!(result.outcome, CommandOutcome::Succeeded);
    assert_eq!(result.result, Some(json!({"stored":true})));
    let fence = roster
        .unresolved_thread_fences
        .first()
        .ok_or("missing unresolved fence")?;
    assert_eq!(fence.thread_id.as_str(), THREAD);
    assert_eq!(fence.participant_id.as_str(), PART);
    assert_eq!(fence.delivery_generation, 2);
    assert_eq!(fence.highest_dispatched_seq, 10);
    Ok(())
}

#[test]
fn bridge_requires_named_fields_at_each_record_boundary() -> TestResult {
    let positional_envelope = br#"[1,3,"roster_sync",[0,true,[],[],[],[],[]]]"#;
    assert!(BridgeFrame::from_json(positional_envelope).is_err());

    let positional_roster =
        br#"{"v":1,"epoch":3,"kind":"roster_sync","payload":[0,true,[],[],[],[],[]]}"#;
    let frame = BridgeFrame::from_json(positional_roster)?;
    assert!(frame.decode_payload::<RosterSyncPayload>().is_err());

    let positional_fence = br#"{"v":1,"epoch":3,"kind":"roster_sync","payload":{
        "chunk_index":0,"is_final":true,"participants":[],"templates":[],"workflows":[],
        "resolved_op_receipts":[],"unresolved_thread_fences":[
            ["thr_00000000000000000000000000","part_00000000000000000000000000",10]
        ]}}"#;
    let frame = BridgeFrame::from_json(positional_fence)?;
    assert!(frame.decode_payload::<RosterSyncPayload>().is_err());
    Ok(())
}

#[test]
fn tagged_enum_schemas_close_every_variant_and_keep_the_discriminator() -> TestResult {
    use utoipa::PartialSchema;

    for (schema, expected_variants) in [
        (BridgeCommand::schema(), 7),
        (NodeEventPayload::schema(), 8),
        (EventStreamFrame::schema(), 3),
    ] {
        let schema = serde_json::to_value(schema)?;
        let variants = schema["oneOf"].as_array().ok_or("expected oneOf")?;
        assert_eq!(variants.len(), expected_variants);
        for variant in variants {
            assert_eq!(variant["type"], "object");
            assert_eq!(variant["additionalProperties"], false);
            assert!(variant["properties"]["type"]["enum"].is_array());
            assert!(
                variant["required"]
                    .as_array()
                    .is_some_and(|required| required.iter().any(|name| name == "type"))
            );
        }
    }
    Ok(())
}

#[test]
fn bridge_and_event_require_string_kinds_and_preserve_untyped_payloads() -> TestResult {
    let invalid = br#"{"v":1,"epoch":3,"kind":{"roster_sync":null},"payload":{}}"#;
    assert!(BridgeFrame::from_json(invalid).is_err());
    let invalid = br#"{"v":1,"epoch":3,"kind":"command_req","payload":{
        "op_id":"op_00000000000000000000000000","actor_id":"alfa","admission_budget_ms":50,
        "delivery_mode":"direct_now","command":{"type":2,"participant_id":"part_00000000000000000000000000"}
    }}"#;
    assert!(
        BridgeFrame::from_json(invalid)?
            .decode_payload::<CommandReqPayload>()
            .is_err()
    );

    let mut frame = json!({"type":"event","event":{
        "seq":1,"event_id":"evt_00000000000000000000000000","source_kind":"node",
        "source_id":"node_00000000000000000000000000","kind":"node.status",
        "aggregate_type":"node","aggregate_id":"n","created_at_ms":0,
        "payload":{"kind":{"node.status":null},"type":1}
    }});
    let EventStreamFrame::Event { event } = serde_json::from_value(frame.clone())? else {
        return Err("expected event".into());
    };
    assert_eq!(event.payload, frame["event"]["payload"]);
    frame["event"]["kind"] = json!({"node.status":null});
    assert!(serde_json::from_value::<EventStreamFrame>(frame).is_err());
    Ok(())
}

#[test]
fn bridge_and_event_nested_validation_and_object_defaults() -> TestResult {
    // RunWorkflow.params and ParticipantWire.capabilities default to {} instead of null
    let principal = "usr_00000000000000000000000000";
    let origin = json!({
        "hub_id": "hub_00000000000000000000000000",
        "issued_node_id": "node_00000000000000000000000000",
        "op_id": OP,
        "run_id": "run_00000000000000000000000000",
        "principal_id": principal,
        "token_id": "tok_00000000000000000000000000",
        "auth_tag": "ab".repeat(32),
    });
    let cmd: CommandReqPayload = serde_json::from_value(json!({
        "op_id": OP,
        "actor_id": principal,
        "admission_budget_ms": 100,
        "delivery_mode": "direct_now",
        "command": {"type": "run_workflow", "workflow_name": "deploy", "workspace_dir": "/work", "origin": origin}
    }))?;
    assert!(matches!(
        &cmd.command,
        BridgeCommand::RunWorkflow { params, .. } if params.is_object()
    ));
    BridgeFrame::encode_json(1, &cmd)?;

    // Reject non-object params on RunWorkflow and non-object capabilities on ParticipantWire
    let bad_params: CommandReqPayload = serde_json::from_value(json!({
        "op_id": OP,
        "actor_id": principal,
        "admission_budget_ms": 100,
        "delivery_mode": "direct_now",
        "command": {"type": "run_workflow", "workflow_name": "deploy", "workspace_dir": "/work", "origin": origin, "params": [1, 2]}
    }))?;
    assert!(BridgeFrame::encode_json(1, &bad_params).is_err());

    let participant: ParticipantWire = serde_json::from_value(json!({
        "participant_id": PART,
        "kind": "agent",
        "name": "coder",
        "state": "idle"
    }))?;
    assert!(participant.capabilities.is_object());

    let mut bad_caps_roster: RosterSyncPayload = serde_json::from_value(empty_roster())?;
    let mut bad_caps_participant = participant.clone();
    bad_caps_participant.capabilities = json!("not-an-object");
    bad_caps_roster.participants.push(bad_caps_participant);
    assert!(BridgeFrame::encode_json(1, &bad_caps_roster).is_err());

    // Reject stale approval fields (including wait_kind/action_hint/summary) on non-awaiting participant
    for stale_case in [
        json!({"participant_id": PART, "kind": "agent", "name": "coder", "state": "idle", "approval_id": "old"}),
        json!({"participant_id": PART, "kind": "agent", "name": "coder", "state": "idle", "wait_kind": "permission"}),
        json!({"participant_id": PART, "kind": "agent", "name": "coder", "state": "idle", "action_hint": "approve"}),
        json!({"participant_id": PART, "kind": "agent", "name": "coder", "state": "idle", "summary": "run cmd"}),
    ] {
        let mut bad_roster: RosterSyncPayload = serde_json::from_value(empty_roster())?;
        bad_roster
            .participants
            .push(serde_json::from_value(stale_case)?);
        assert!(BridgeFrame::encode_json(1, &bad_roster).is_err());
    }

    for stale_event in [
        json!({"type": "participant_state_changed", "participant_id": PART, "state": "idle", "wait_kind": "permission"}),
        json!({"type": "participant_state_changed", "participant_id": PART, "state": "idle", "action_hint": "approve"}),
        json!({"type": "participant_state_changed", "participant_id": PART, "state": "idle", "summary": "run cmd"}),
    ] {
        let event: NodeEventPayload = serde_json::from_value(stale_event)?;
        assert!(BridgeFrame::encode_json(1, &event).is_err());
    }

    // Reject bad nested attachment, question+answer, empty approval_id, bad step_key, bad seq range
    let bad_send: CommandReqPayload = serde_json::from_value(json!({
        "op_id": OP,
        "actor_id": "operator:alfa",
        "admission_budget_ms": 100,
        "delivery_mode": "direct_now",
        "command": {
            "type": "send_message",
            "message_id": "msg_00000000000000000000000000",
            "sender_kind": "human",
            "sender_name": "Operator",
            "recipient_id": PART,
            "body": "hi",
            "attachments": [{
                "blob_id": "blob_00000000000000000000000000",
                "name": "bad\nname",
                "mime_type": "text/plain",
                "size_bytes": 1,
                "sha256": "a".repeat(64)
            }]
        }
    }))?;
    assert!(BridgeFrame::encode_json(1, &bad_send).is_err());

    let both_qa: CommandReqPayload = serde_json::from_value(json!({
        "op_id": OP,
        "actor_id": "operator:alfa",
        "admission_budget_ms": 100,
        "delivery_mode": "direct_now",
        "command": {
            "type": "send_message",
            "message_id": "msg_00000000000000000000000000",
            "sender_kind": "agent",
            "sender_name": "reviewer",
            "recipient_id": PART,
            "body": "hi",
            "question": {"prompt": "q?", "mode": "text"},
            "answer": {"text": "a"}
        }
    }))?;
    assert!(BridgeFrame::encode_json(1, &both_qa).is_err());

    let bad_approval: CommandReqPayload = serde_json::from_value(json!({
        "op_id": OP,
        "actor_id": "operator:alfa",
        "admission_budget_ms": 100,
        "delivery_mode": "direct_now",
        "command": {
            "type": "respond_approval",
            "participant_id": PART,
            "decision": {"approval_id": " ", "action": "approve"}
        }
    }))?;
    assert!(BridgeFrame::encode_json(1, &bad_approval).is_err());

    let bad_thread: ThreadDeliverPayload = serde_json::from_value(json!({
        "delivery_generation": 0,
        "delivery_id": OP,
        "thread_id": THREAD,
        "member_id": PART,
        "from_seq": 10,
        "to_seq": 6,
        "posts": [],
        "delivery_mode": "queue_until_idle",
        "admission_budget_ms": 100
    }))?;
    assert!(BridgeFrame::encode_json(1, &bad_thread).is_err());

    let bad_step: NodeEventPayload = serde_json::from_value(json!({
        "type": "workflow_step_completed",
        "run_id": "run_00000000000000000000000000",
        "step_key": "bad key with spaces",
        "status": "completed"
    }))?;
    assert!(BridgeFrame::encode_json(1, &bad_step).is_err());
    assert!(
        serde_json::from_value::<NodeEventPayload>(json!({
            "type": "workflow_log",
            "run_id": "run_00000000000000000000000000",
            "level": "unknown_level",
            "message": "hi"
        }))
        .is_err()
    );
    let good_wf = NodeEventPayload::WorkflowRunFinished {
        run_id: "run_00000000000000000000000000".parse()?,
        workflow_name: "deploy".into(),
        state: WorkflowRunState::Completed,
        result: None,
        error: None,
    };
    BridgeFrame::encode_json(1, &good_wf)?;
    let bad_wf = NodeEventPayload::WorkflowRunFinished {
        run_id: "run_00000000000000000000000000".parse()?,
        workflow_name: "deploy".into(),
        state: WorkflowRunState::Running,
        result: None,
        error: None,
    };
    assert!(BridgeFrame::encode_json(1, &bad_wf).is_err());

    // EventEnvelope validation negative cases
    let base_event = json!({
        "seq": 1,
        "event_id": "evt_00000000000000000000000000",
        "source_kind": "node",
        "source_id": "node_00000000000000000000000000",
        "kind": "node.status",
        "aggregate_type": "node",
        "aggregate_id": "node_00000000000000000000000000",
        "actor_id": null,
        "created_at_ms": 1,
        "payload": {}
    });
    serde_json::from_value::<EventEnvelope>(base_event.clone())?.validate()?;

    let mut wrong_source = base_event.clone();
    wrong_source["source_kind"] = json!("hub");
    assert!(
        serde_json::from_value::<EventEnvelope>(wrong_source)?
            .validate()
            .is_err()
    );

    let mut blank_agg = base_event.clone();
    blank_agg["aggregate_id"] = json!("   ");
    assert!(
        serde_json::from_value::<EventEnvelope>(blank_agg)?
            .validate()
            .is_err()
    );

    let mut non_obj = base_event.clone();
    non_obj["payload"] = Value::Null;
    assert!(
        serde_json::from_value::<EventEnvelope>(non_obj)?
            .validate()
            .is_err()
    );

    let mut wrong_state = base_event.clone();
    wrong_state["kind"] = json!("participant.awaiting_approval");
    wrong_state["payload"] = json!({"state": "idle"});
    assert!(
        serde_json::from_value::<EventEnvelope>(wrong_state)?
            .validate()
            .is_err()
    );

    for stale_payload in [
        json!({"state": "idle", "can_respond_remotely": true, "approval_id": "a1"}),
        json!({"state": "idle", "wait_kind": "permission"}),
        json!({"state": "idle", "action_hint": "review"}),
        json!({"state": "idle", "summary": "run cmd"}),
    ] {
        let mut stale_state = base_event.clone();
        stale_state["kind"] = json!("participant.state_changed");
        stale_state["payload"] = stale_payload;
        assert!(
            serde_json::from_value::<EventEnvelope>(stale_state)?
                .validate()
                .is_err()
        );
    }

    let mut bad_answered = base_event;
    bad_answered["kind"] = json!("question.answered");
    bad_answered["payload"] = json!({
        "question_message_id": "msg_00000000000000000000000000",
        "answer_message_id": "msg_00000000000000000000000001",
        "answered_by": "operator",
        "answer": {"selected_option_ids": ["a"], "text": "   "}
    });
    assert!(
        serde_json::from_value::<EventEnvelope>(bad_answered.clone())?
            .validate()
            .is_err()
    );
    bad_answered["payload"]["answer"] = json!({"selected_option_ids": ["a", "a"]});
    assert!(
        serde_json::from_value::<EventEnvelope>(bad_answered.clone())?
            .validate()
            .is_err()
    );
    bad_answered["payload"]["answer"] = json!({"text": "x".repeat(8001)});
    assert!(
        serde_json::from_value::<EventEnvelope>(bad_answered)?
            .validate()
            .is_err()
    );

    Ok(())
}

#[test]
fn author_kind_and_strict_display_handle_actor_validation() -> TestResult {
    for (kind, wire) in [
        (AuthorKind::Human, "human"),
        (AuthorKind::Agent, "agent"),
        (AuthorKind::Service, "service"),
    ] {
        assert_eq!(kind.as_str(), wire);
        assert_eq!(wire.parse::<AuthorKind>()?, kind);
        assert_eq!(serde_json::to_value(kind)?, json!(wire));
    }
    for rejected in ["system", "workflow", "operator", ""] {
        assert!(rejected.parse::<AuthorKind>().is_err());
        assert!(serde_json::from_value::<AuthorKind>(json!(rejected)).is_err());
    }

    assert!(validate_display_name("Orchestrateur d’équipe").is_ok());
    assert!(validate_label("").is_ok());
    assert!(validate_actor_handle("worker-1").is_ok());
    assert!(validate_actor_id("node_01/part_01").is_ok());
    assert!(validate_display_name(&"a".repeat(128)).is_ok());
    assert!(validate_display_name(&"a".repeat(129)).is_err());

    for bad in [
        "",
        "   ",
        "bad\nline",
        "bidi\u{202E}spoof",
        "line\u{2028}sep",
        "para\u{2029}sep",
        "isolate\u{2066}x",
        "zwsp\u{200B}spoof",
        "bom\u{FEFF}spoof",
        "shy\u{00AD}spoof",
        "\u{2060}",
        "operator\u{2060}",
        "cgj\u{034F}x",
        "mvs\u{180E}x",
        "\u{3164}",
        "hangul\u{115F}x",
        "annot\u{FFF9}x",
        "tag\u{E0020}smuggle",
    ] {
        assert!(validate_display_name(bad).is_err(), "{bad:?}");
        assert!(validate_actor_handle(bad).is_err(), "{bad:?}");
        assert!(validate_actor_id(bad).is_err(), "{bad:?}");
    }
    assert!(validate_actor_handle("has space").is_err());
    assert!(validate_actor_id("has space").is_err());
    assert!(validate_label("bidi\u{202E}").is_err());
    assert!(validate_label("zwsp\u{200B}").is_err());
    assert!(validate_label("wj\u{2060}").is_err());
    assert!(validate_label("tag\u{E0020}").is_err());

    // BridgeCommand::SendMessage validates sender_name and carries sender_kind.
    let valid_send = json!({
        "op_id": OP,
        "actor_id": "usr_00000000000000000000000001",
        "admission_budget_ms": 100,
        "delivery_mode": "direct_now",
        "command": {
            "type": "send_message",
            "message_id": "msg_00000000000000000000000000",
            "sender_kind": "human",
            "sender_name": "Hub Admin",
            "recipient_id": PART,
            "body": "hello"
        }
    });
    strict_round_trip::<CommandReqPayload>(valid_send.clone())?;

    let mut bad_sender_name = valid_send.clone();
    bad_sender_name["command"]["sender_name"] = json!("Admin\u{200B}");
    assert!(
        BridgeFrame::encode_json(
            1,
            &serde_json::from_value::<CommandReqPayload>(bad_sender_name)?
        )
        .is_err()
    );
    let mut bad_actor = valid_send;
    bad_actor["actor_id"] = json!("actor with space");
    assert!(
        BridgeFrame::encode_json(1, &serde_json::from_value::<CommandReqPayload>(bad_actor)?)
            .is_err()
    );

    // ThreadPostWire carries author_kind and strictly validates author_actor_id & author_handle.
    let valid_thread = json!({
        "delivery_generation": 0,
        "delivery_id": OP,
        "thread_id": THREAD,
        "member_id": PART,
        "from_seq": 1,
        "to_seq": 1,
        "posts": [{
            "seq": 1,
            "post_id": "msg_00000000000000000000000001",
            "author_actor_id": "usr_00000000000000000000000001",
            "author_kind": "human",
            "author_handle": "owner",
            "body": "hi",
            "created_at_ms": 1
        }],
        "delivery_mode": "queue_until_idle",
        "admission_budget_ms": 100
    });
    strict_round_trip::<ThreadDeliverPayload>(valid_thread.clone())?;

    let mut bad_handle = valid_thread;
    bad_handle["posts"][0]["author_handle"] = json!("bad handle");
    assert!(
        BridgeFrame::encode_json(
            1,
            &serde_json::from_value::<ThreadDeliverPayload>(bad_handle)?
        )
        .is_err()
    );
    Ok(())
}
