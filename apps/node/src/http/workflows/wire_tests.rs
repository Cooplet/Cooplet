use cooplet_protocol::{
    AnswerPayload, AttachmentRef, AuthorKind, BlobId, DeliveryState, EventEnvelope, EventId,
    EventStreamFrame, MessageId, NodeId, QuestionMode, QuestionOption, QuestionPayload,
    ThreadPinSetRequest, ThreadPostWire, canonical_sha256, validate_step_key,
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use super::OperationView;
use crate::{delivery::SendMessageResponse, workflows::agents::AgentTurnResult};
use cooplet_protocol::{AggregateType, EventKind, OperationId, RunId, SourceKind};

#[test]
fn sdk_wire_fixture_matches_serialized_rust_types() -> Result<(), Box<dyn std::error::Error>> {
    let fixture: Value = serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../packages/workflow-sdk/test/fixtures/wire.json"
    )))?;
    let run_id = RunId::parse("run_00000000000000000000000000")?;
    let operation_id = OperationId::parse("op_00000000000000000000000002")?;
    let question_id = MessageId::parse("msg_00000000000000000000000004")?;
    let answer_id = MessageId::parse("msg_00000000000000000000000003")?;
    let attachment = AttachmentRef {
        blob_id: BlobId::parse("blob_00000000000000000000000001")?,
        name: "demo.txt".into(),
        mime_type: "text/plain".into(),
        size_bytes: 4,
        sha256: format!("{:x}", Sha256::digest(b"demo")),
    };
    attachment.validate()?;
    assert_eq!(serde_json::to_value(&attachment)?, fixture["attachment"]);

    let send_receipts = [
        SendMessageResponse {
            operation_id: operation_id.clone(),
            message_id: Some(answer_id.clone()),
            delivery_state: DeliveryState::Accepted,
            in_reply_to: Some(question_id.clone()),
        },
        SendMessageResponse {
            operation_id: OperationId::parse("op_00000000000000000000000005")?,
            message_id: None,
            delivery_state: DeliveryState::Dispatched,
            in_reply_to: None,
        },
    ];
    assert_eq!(
        serde_json::to_value(send_receipts)?,
        fixture["send_receipts"]
    );

    let posts = [
        ThreadPostWire {
            seq: 1,
            post_id: question_id.clone(),
            author_actor_id: run_id.to_string(),
            author_kind: AuthorKind::Service,
            author_handle: "workflow".into(),
            in_reply_to_post_id: None,
            body: "Choose a route".into(),
            mentions: Vec::new(),
            attachments: Vec::new(),
            question: Some(QuestionPayload {
                prompt: "Choose a route".into(),
                mode: QuestionMode::Single,
                options: vec![
                    QuestionOption {
                        id: "yes".into(),
                        label: "Continue".into(),
                        description: Some("Continue automatically".into()),
                    },
                    QuestionOption {
                        id: "no".into(),
                        label: "Stop".into(),
                        description: None,
                    },
                ],
                allow_free_text: false,
                expires_at_ms: Some(50),
            }),
            answer: None,
            created_at_ms: 1,
        },
        ThreadPostWire {
            seq: 2,
            post_id: answer_id.clone(),
            author_actor_id: "usr_00000000000000000000000001".into(),
            author_kind: AuthorKind::Human,
            author_handle: "operator".into(),
            in_reply_to_post_id: Some(question_id),
            body: "Continue".into(),
            mentions: Vec::new(),
            attachments: vec![attachment],
            question: None,
            answer: Some(AnswerPayload {
                selected_option_ids: vec!["yes".into()],
                text: None,
            }),
            created_at_ms: 2,
        },
    ];
    for post in &posts {
        post.validate()?;
    }
    assert_eq!(serde_json::to_value(posts)?, fixture["posts"]);
    let pin = ThreadPinSetRequest {
        post_id: Some(answer_id),
        expected_version: Some(1),
        value_json: json!({"ready": true}),
    };
    assert_eq!(serde_json::to_value(pin)?, fixture["pin"]);

    let completed: AgentTurnResult = serde_json::from_value(json!({
        "status": "completed", "text": "Built", "structured": { "files": ["work.ts"] }
    }))?;
    let cancelled: AgentTurnResult = serde_json::from_value(json!({
        "status": "cancelled", "text": "", "structured": null
    }))?;
    let result = serde_json::to_value(&completed)?;
    assert_eq!(
        serde_json::to_value([completed, cancelled])?,
        fixture["turn_results"]
    );
    let operation = OperationView::Succeeded {
        operation_id: operation_id.clone(),
        result,
    };
    assert_eq!(serde_json::to_value(operation)?, fixture["operation"]);

    let event = EventEnvelope {
        seq: 19,
        event_id: EventId::parse("evt_00000000000000000000000000")?,
        source_kind: SourceKind::Node,
        source_id: NodeId::parse("node_00000000000000000000000002")?.into(),
        kind: EventKind::WorkflowOperationFinished,
        aggregate_type: AggregateType::WorkflowRun,
        aggregate_id: run_id.to_string(),
        actor_id: Some(run_id.to_string()),
        created_at_ms: 17,
        payload: json!({"operation_id": operation_id}),
    };
    event.validate()?;
    assert_eq!(
        serde_json::to_value(EventStreamFrame::Event { event })?,
        fixture["event"]
    );

    validate_step_key("a")?;
    assert!(validate_step_key("a\n").is_err());
    assert_eq!(fixture["step_key"], "a");
    assert_eq!(
        fixture["first_effect_key"],
        canonical_sha256(&("cooplet.workflow.step.v1", run_id, "a", 0_u32))?
    );
    Ok(())
}
