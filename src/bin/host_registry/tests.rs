use crate::{execute_client_command, Command};
use prost::Message;
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};
use temporalio_client::{
    callback_based::{CallbackBasedGrpcService, GrpcSuccessResponse},
    tonic::Status,
    Client, ClientOptions, Connection, ConnectionOptions,
};
use temporalio_common::protos::temporal::api::{
    common::v1::{Payload, Payloads, WorkflowExecution},
    enums::v1::UpdateWorkflowExecutionLifecycleStage,
    update::v1::{outcome, Outcome, UpdateRef},
    workflowservice::v1::{
        PollWorkflowExecutionUpdateRequest, QueryWorkflowRequest, QueryWorkflowResponse,
        UpdateWorkflowExecutionRequest, UpdateWorkflowExecutionResponse,
    },
};

const ORIGINAL: &str = "9e3676b0-7636-4401-b456-a659b913b2bd";
const OTHER: &str = "8794bfcd-1901-47c9-8b42-5633130ead24";

#[test]
fn capability_identifies_both_run_pinned_commands() {
    assert_eq!(
        super::capabilities(),
        json!({
            "version": "runspindle.host-registry-capabilities.v1",
            "admit_host": "pinned-run-id-v1",
            "host_registry": "pinned-run-id-v1"
        })
    );
}

fn command(name: &str) -> Value {
    let mut cmd = json!({"command": name, "registry_id": "host-registry", "run_id": ORIGINAL});
    if name == "admit_host" {
        cmd["request"] = json!({"version": "runspindle.integration.v1", "admission": {
            "version": "runspindle.runtime.v1", "delivery_namespace": "synthetic", "delivery_id": "delivery-1",
            "task_id": "task-1", "revision": 1, "operation_id": "op-1", "policy_revision": "p-1",
            "host_id": "host-1", "workspace_id": "ws-1", "lease_epoch": 1, "predecessor_revision": null,
            "normalized_digest": "a".repeat(64), "grant_ref": "grant-1"}});
    }
    cmd
}

#[test]
fn both_commands_require_full_locators_during_decode() {
    for name in ["admit_host", "host_registry"] {
        let mut missing = command(name);
        missing.as_object_mut().unwrap().remove("run_id");
        assert!(serde_json::from_value::<Command>(missing).is_err());
        for bad in [
            Value::Null,
            json!(false),
            json!(""),
            json!("00000000-0000-0000-0000-000000000000"),
            json!(ORIGINAL.to_uppercase()),
            json!(ORIGINAL.replace('-', "")),
            json!("../other"),
            json!("unspecified"),
        ] {
            let mut invalid = command(name);
            invalid["run_id"] = bad;
            assert!(serde_json::from_value::<Command>(invalid).is_err());
        }
        let mut invalid = command(name);
        invalid["registry_id"] = json!("invalid/registry");
        assert!(serde_json::from_value::<Command>(invalid).is_err());
    }
}

#[derive(Clone, Copy)]
enum Reply {
    Missing,
    Accepted(&'static str),
    Completed,
}

fn payload(value: Value) -> Payloads {
    Payloads {
        payloads: vec![Payload {
            metadata: [("encoding".into(), b"json/plain".to_vec())].into(),
            data: serde_json::to_vec(&value).unwrap(),
            ..Default::default()
        }],
    }
}

// Decode what leaves the actual SDK command dispatcher. A callback transport keeps the
// test in-process even when the supplied URI has no resolver or Temporal server.
async fn capture(name: &str, reply: Reply) -> (anyhow::Result<Value>, Vec<String>) {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let captured = Arc::clone(&calls);
    let transport = CallbackBasedGrpcService {
        callback: Arc::new(move |rpc| {
            let captured = Arc::clone(&captured);
            Box::pin(async move {
                let (namespace, execution) = match rpc.rpc.as_str() {
                    "QueryWorkflow" => {
                        let request = QueryWorkflowRequest::decode(rpc.proto).unwrap();
                        (request.namespace, request.execution.unwrap())
                    }
                    "UpdateWorkflowExecution" => {
                        let request = UpdateWorkflowExecutionRequest::decode(rpc.proto).unwrap();
                        (request.namespace, request.workflow_execution.unwrap())
                    }
                    "PollWorkflowExecutionUpdate" => {
                        let request =
                            PollWorkflowExecutionUpdateRequest::decode(rpc.proto).unwrap();
                        (
                            request.namespace,
                            request.update_ref.unwrap().workflow_execution.unwrap(),
                        )
                    }
                    unexpected => panic!("unexpected RPC {unexpected}"),
                };
                assert_eq!(namespace, "default");
                assert_eq!(execution.workflow_id, "host-registry");
                assert_eq!(execution.run_id, ORIGINAL);
                captured.lock().unwrap().push(rpc.rpc.clone());
                let proto = match (rpc.rpc.as_str(), reply) {
                    ("QueryWorkflow", Reply::Completed) => QueryWorkflowResponse {
                        query_result: Some(payload(json!(
                            runspindle_core::runtime::RegistryState::default()
                        ))),
                        ..Default::default()
                    }
                    .encode_to_vec(),
                    ("UpdateWorkflowExecution", Reply::Accepted(reply_run)) => {
                        UpdateWorkflowExecutionResponse {
                            stage: UpdateWorkflowExecutionLifecycleStage::Accepted as i32,
                            update_ref: Some(UpdateRef {
                                workflow_execution: Some(WorkflowExecution {
                                    run_id: reply_run.into(),
                                    ..execution
                                }),
                                ..Default::default()
                            }),
                            ..Default::default()
                        }
                        .encode_to_vec()
                    }
                    ("UpdateWorkflowExecution", Reply::Completed) => {
                        UpdateWorkflowExecutionResponse {
                            stage: UpdateWorkflowExecutionLifecycleStage::Completed as i32,
                            update_ref: Some(UpdateRef {
                                workflow_execution: Some(execution),
                                ..Default::default()
                            }),
                            outcome: Some(Outcome {
                                value: Some(outcome::Value::Success(payload(
                                    json!({"status":"duplicate_delivery", "job_id":"existing-job"}),
                                ))),
                            }),
                            ..Default::default()
                        }
                        .encode_to_vec()
                    }
                    _ => return Err(Status::not_found("original run missing")),
                };
                Ok(GrpcSuccessResponse {
                    headers: Default::default(),
                    proto,
                })
            })
        }),
    };
    let mut options = ConnectionOptions::new("http://temporal:7233".parse::<url::Url>().unwrap())
        .service_override(transport)
        .dns_load_balancing(None)
        .build();
    options.set_skip_get_system_info(true);
    let client = Client::new(
        Connection::connect(options).await.unwrap(),
        ClientOptions::new("default").build(),
    )
    .unwrap();
    let input = serde_json::from_value::<Command>(command(name)).unwrap();
    let result = execute_client_command(&client, input).await;
    let trace = calls.lock().unwrap().clone();
    (result, trace)
}

#[tokio::test]
async fn not_found_does_not_start_or_retry_by_workflow_id() {
    for (name, rpc) in [
        ("host_registry", "QueryWorkflow"),
        ("admit_host", "UpdateWorkflowExecution"),
    ] {
        let (err, trace) = capture(name, Reply::Missing).await;
        let err = format!("{:#}", err.unwrap_err());
        assert!(err.contains("original run missing"), "{err}");
        assert_eq!(trace, [rpc]);
    }
}

#[tokio::test]
async fn update_result_poll_keeps_original_run_and_rejects_redirect() {
    for run in [ORIGINAL, ""] {
        let (err, trace) = capture("admit_host", Reply::Accepted(run)).await;
        let err = format!("{:#}", err.unwrap_err());
        assert!(err.contains("original run missing"), "{err}");
        assert_eq!(
            trace,
            ["UpdateWorkflowExecution", "PollWorkflowExecutionUpdate"]
        );
    }
    let (err, trace) = capture("admit_host", Reply::Accepted(OTHER)).await;
    let err = format!("{:#}", err.unwrap_err());
    assert!(err.contains("changed the original run ID"), "{err}");
    assert_eq!(trace, ["UpdateWorkflowExecution"]);
}

#[tokio::test]
async fn pinned_commands_return_original_typed_results() {
    let (query, calls) = capture("host_registry", Reply::Completed).await;
    assert_eq!(
        query.unwrap(),
        json!(runspindle_core::runtime::RegistryState::default())
    );
    assert_eq!(calls, ["QueryWorkflow"]);
    let (admitted, calls) = capture("admit_host", Reply::Completed).await;
    assert_eq!(
        admitted.unwrap(),
        json!({"status": "duplicate_delivery", "job_id": "existing-job"})
    );
    assert_eq!(calls, ["UpdateWorkflowExecution"]);
}
