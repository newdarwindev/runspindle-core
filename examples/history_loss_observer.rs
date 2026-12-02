//! Read-only, fixed-endpoint helper for the disposable Host history-loss fixture.
use anyhow::{ensure, Context};
use serde_json::{json, Value};
use std::time::Duration;
use temporalio_client::tonic::{transport::Endpoint, Code, Status};
use temporalio_common::protos::temporal::api::{
    common::v1::WorkflowExecution,
    enums::v1::UpdateWorkflowExecutionLifecycleStage,
    history::v1::history_event::Attributes,
    update::v1::{outcome, UpdateRef, WaitPolicy},
    workflowservice::v1::{
        workflow_service_client::WorkflowServiceClient, DescribeWorkflowExecutionRequest,
        GetWorkflowExecutionHistoryRequest, PollWorkflowExecutionUpdateRequest,
    },
};
use uuid::Uuid;

const NAMESPACE: &str = "default";
const DEADLINE: Duration = Duration::from_secs(8);

fn canonical_id(text: &str) -> bool {
    Uuid::parse_str(text).is_ok_and(|id| !id.is_nil() && id.hyphenated().to_string() == text)
}

fn validate(method: &str, workflow: &str, run: &str, update: Option<&str>) -> anyhow::Result<()> {
    let registry = workflow == "admission-registry";
    let child = workflow.strip_prefix("job-").is_some_and(|value| {
        value.len() == 64
            && value
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    });
    ensure!(
        (registry || child) && canonical_id(run),
        "invalid synthetic execution"
    );
    match method {
        "describe" | "show" => ensure!(update.is_none(), "unexpected update ID"),
        "poll" => ensure!(
            registry && update.is_some_and(canonical_id),
            "invalid synthetic update"
        ),
        _ => anyhow::bail!("unknown read operation"),
    }
    Ok(())
}

async fn observe(
    method: &str,
    workflow: &str,
    run: &str,
    update: Option<&str>,
) -> anyhow::Result<Value> {
    validate(method, workflow, run, update)?;
    let channel = Endpoint::from_static("http://temporal:7233")
        .connect_timeout(DEADLINE)
        .timeout(DEADLINE)
        .connect()
        .await?;
    let mut service = WorkflowServiceClient::new(channel);
    read(&mut service, method, workflow, run, update).await
}

// The generated client sends one RPC. There is no SDK discovery or retry.
async fn read<T>(
    service: &mut WorkflowServiceClient<T>,
    method: &str,
    workflow: &str,
    run: &str,
    update: Option<&str>,
) -> anyhow::Result<Value>
where
    T: temporalio_client::tonic::client::GrpcService<temporalio_client::tonic::body::Body>,
    T::Error: Into<temporalio_client::tonic::codegen::StdError>,
    T::ResponseBody: temporalio_client::tonic::codegen::Body<Data = temporalio_client::tonic::codegen::Bytes>
        + Send
        + 'static,
    <T::ResponseBody as temporalio_client::tonic::codegen::Body>::Error:
        Into<temporalio_client::tonic::codegen::StdError> + Send,
{
    let execution = WorkflowExecution {
        workflow_id: workflow.into(),
        run_id: run.into(),
    };
    let result: Result<Value, Status> = match method {
        "describe" => {
            let request = DescribeWorkflowExecutionRequest {
                namespace: NAMESPACE.into(),
                execution: Some(execution.clone()),
            };
            service
                .describe_workflow_execution(request)
                .await
                .map(|response| {
                    let returned = response
                        .into_inner()
                        .workflow_execution_info
                        .and_then(|info| info.execution);
                    json!({"execution_matches": returned == Some(execution)})
                })
        }
        "show" => {
            let request = GetWorkflowExecutionHistoryRequest {
                namespace: NAMESPACE.into(),
                execution: Some(execution),
                maximum_page_size: 1,
                wait_new_event: false,
                skip_archival: true,
                ..Default::default()
            };
            service.get_workflow_execution_history(request).await.map(|response| {
                let first = response.into_inner().history.and_then(|history| history.events.into_iter().next());
                let matches = first.is_some_and(|event| {
                    event.event_id == 1 && matches!(event.attributes,
                        Some(Attributes::WorkflowExecutionStartedEventAttributes(start)) if start.original_execution_run_id == run)
                });
                json!({"execution_matches":matches})
            })
        }
        "poll" => {
            let reference = UpdateRef {
                workflow_execution: Some(execution),
                update_id: update.context("missing update")?.into(),
            };
            let request = PollWorkflowExecutionUpdateRequest {
                namespace: NAMESPACE.into(),
                update_ref: Some(reference.clone()),
                identity: "history-loss-observer".into(),
                wait_policy: Some(WaitPolicy {
                    lifecycle_stage: UpdateWorkflowExecutionLifecycleStage::Completed as i32,
                }),
            };
            service.poll_workflow_execution_update(request).await.map(|response| {
                let response = response.into_inner();
                let reply: Option<Value> = match response.outcome.and_then(|o|o.value) {
                    Some(outcome::Value::Success(payloads)) if payloads.payloads.len()==1 => serde_json::from_slice(&payloads.payloads[0].data).ok(),
                    _ => None,
                };
                json!({"execution_matches":response.update_ref == Some(reference),
                       "completed":response.stage == UpdateWorkflowExecutionLifecycleStage::Completed as i32,
                       "reply":reply})
            })
        }
        _ => anyhow::bail!("unknown read operation"),
    };
    let (code, observation) = match result {
        Ok(observation) => (Code::Ok, observation),
        Err(status) => (status.code(), json!({"message":status.message()})),
    };
    Ok(
        json!({"method":method,"namespace":NAMESPACE,"workflow_id":workflow,"run_id":run,"update_id":update,
        "grpc_status":code as i32,"observation":observation}),
    )
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> anyhow::Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    ensure!(
        (3..=4).contains(&args.len()),
        "expected method, workflow, run and optional update"
    );
    let evidence = tokio::time::timeout(
        DEADLINE,
        observe(
            &args[0],
            &args[1],
            &args[2],
            args.get(3).map(String::as_str),
        ),
    )
    .await??;
    println!("{}", serde_json::to_string(&evidence)?);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    const ID: &str = "c0a801fa-1234-4abc-8fab-123456abcdef";
    #[test]
    fn allow_only_complete_bound_synthetic_read_requests() {
        let child = format!("job-{}", "a".repeat(64));
        assert!(validate("show", &child, ID, None).is_ok());
        assert!(validate("poll", "admission-registry", ID, Some(ID)).is_ok());
        for (method, workflow, run, update) in [
            ("update", "admission-registry", ID, None),
            ("show", "other", ID, None),
            ("describe", "admission-registry", "", None),
            ("poll", child.as_str(), ID, Some(ID)),
            ("poll", "admission-registry", ID, None),
            ("show", "admission-registry", ID, Some(ID)),
            (
                "poll",
                "admission-registry",
                ID,
                Some("c0a801fa12344abc8fab123456abcdef"),
            ),
        ] {
            assert!(validate(method, workflow, run, update).is_err());
        }
    }
    #[derive(Clone)]
    struct Capture {
        code: Code,
        calls: std::sync::Arc<std::sync::Mutex<Vec<(String, Vec<u8>)>>>,
    }

    impl
        temporalio_client::tonic::codegen::Service<
            temporalio_client::tonic::codegen::http::Request<temporalio_client::tonic::body::Body>,
        > for Capture
    {
        type Response =
            temporalio_client::tonic::codegen::http::Response<temporalio_client::tonic::body::Body>;
        type Error = std::convert::Infallible;
        type Future = temporalio_client::tonic::codegen::BoxFuture<Self::Response, Self::Error>;
        fn poll_ready(
            &mut self,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Result<(), Self::Error>> {
            std::task::Poll::Ready(Ok(()))
        }
        fn call(
            &mut self,
            request: temporalio_client::tonic::codegen::http::Request<
                temporalio_client::tonic::body::Body,
            >,
        ) -> Self::Future {
            use temporalio_client::tonic::codegen::Body;
            let calls = self.calls.clone();
            let code = self.code;
            Box::pin(async move {
                let (head, mut body) = request.into_parts();
                let mut data = Vec::new();
                while let Some(frame) =
                    futures::future::poll_fn(|cx| std::pin::Pin::new(&mut body).poll_frame(cx))
                        .await
                {
                    if let Ok(bytes) = frame.unwrap().into_data() {
                        data.extend_from_slice(&bytes);
                    }
                }
                assert!(data.len() >= 5 && data[0] == 0);
                assert_eq!(
                    u32::from_be_bytes(data[1..5].try_into().unwrap()) as usize,
                    data.len() - 5
                );
                calls
                    .lock()
                    .unwrap()
                    .push((head.uri.path().to_owned(), data[5..].to_vec()));
                Ok(Status::new(code, "Workflow execution not found").into_http())
            })
        }
    }

    #[tokio::test]
    async fn wire_reads_preserve_execution_and_typed_status_without_fallback() {
        use prost::Message;
        // The same misleading message has a different status. Capture the actual gRPC request.
        for code in [
            Code::NotFound,
            Code::Internal,
            Code::PermissionDenied,
            Code::InvalidArgument,
            Code::FailedPrecondition,
            Code::Unauthenticated,
            Code::Cancelled,
        ] {
            for (method, rpc) in [
                ("describe", "DescribeWorkflowExecution"),
                ("show", "GetWorkflowExecutionHistory"),
                ("poll", "PollWorkflowExecutionUpdate"),
            ] {
                let capture = Capture {
                    code,
                    calls: Default::default(),
                };
                let calls = capture.calls.clone();
                let mut service = WorkflowServiceClient::new(capture);
                let update = (method == "poll").then_some(ID);
                let receipt = read(&mut service, method, "admission-registry", ID, update)
                    .await
                    .unwrap();
                assert_eq!(receipt["grpc_status"], code as i32);
                let trace = calls.lock().unwrap();
                assert_eq!(trace.len(), 1);
                assert_eq!(
                    trace[0].0,
                    format!("/temporal.api.workflowservice.v1.WorkflowService/{rpc}")
                );
                let bytes = trace[0].1.as_slice();
                let (namespace, execution) = match method {
                    "describe" => {
                        let q = DescribeWorkflowExecutionRequest::decode(bytes).unwrap();
                        (q.namespace, q.execution)
                    }
                    "show" => {
                        let q = GetWorkflowExecutionHistoryRequest::decode(bytes).unwrap();
                        assert!(
                            q.skip_archival && !q.wait_new_event && q.next_page_token.is_empty()
                        );
                        assert_eq!(q.maximum_page_size, 1);
                        (q.namespace, q.execution)
                    }
                    _ => {
                        let q = PollWorkflowExecutionUpdateRequest::decode(bytes).unwrap();
                        let r = q.update_ref.unwrap();
                        assert_eq!(r.update_id, ID);
                        assert_eq!(
                            q.wait_policy.unwrap().lifecycle_stage,
                            UpdateWorkflowExecutionLifecycleStage::Completed as i32
                        );
                        (q.namespace, r.workflow_execution)
                    }
                };
                assert_eq!(namespace, "default");
                assert_eq!(
                    execution,
                    Some(WorkflowExecution {
                        workflow_id: "admission-registry".into(),
                        run_id: ID.into()
                    })
                );
            }
        }
    }
}
