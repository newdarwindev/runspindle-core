#[path = "checkpoints/mod.rs"]
mod admission_checkpoints;
#[cfg(feature = "host-runtime")]
#[path = "host_registry/mod.rs"]
mod host_registry;
#[cfg(feature = "artifact-store")]
#[path = "smoke/mod.rs"]
mod smoke;
#[cfg(feature = "verified-authority")]
#[path = "synthetic_authority.rs"]
mod synthetic_authority;
// Explicit synthetic development CLI; never resolves credentials or production configuration.
#[cfg(feature = "host-runtime")]
use runspindle_core::integration::*;
use runspindle_core::runtime::*;
#[cfg(feature = "delivery-runtime")]
use runspindle_core::{
    delivery_runtime::{artifact_command, DeliveryPorts, DeliveryWorkflow},
    outbox::DeliveryRequest,
};
use serde::Deserialize;
use std::{io::Read, path::PathBuf, time::Duration};
use temporalio_client::{
    Client, ClientOptions, Connection, ConnectionOptions, WorkflowStartOptions,
};
use temporalio_sdk::{
    workflow_replayer::{WorkflowReplayer, WorkflowReplayerOptions},
    Runtime, Worker, WorkerOptions,
};

// An empty run cannot reconstruct admission reservations from a closed run.
fn admission_start_options(queue: &str, workflow_id: String) -> WorkflowStartOptions {
    WorkflowStartOptions::new(queue, workflow_id)
        .id_reuse_policy(temporalio_client::WorkflowIdReusePolicy::RejectDuplicate)
        .id_conflict_policy(temporalio_client::WorkflowIdConflictPolicy::Fail)
        .build()
}

#[derive(Deserialize)]
#[serde(tag = "command", rename_all = "snake_case", deny_unknown_fields)]
enum Command {
    #[cfg(feature = "artifact-store")]
    StartBrowser {
        target: runspindle_core::browser_effect_wire::Target,
    },
    #[cfg(feature = "artifact-store")]
    Browser {
        workflow_id: String,
    },
    #[cfg(feature = "artifact-store")]
    ReconcileBrowser {
        workflow_id: String,
        target: runspindle_core::browser_effect_wire::Target,
    },
    #[cfg(feature = "artifact-store")]
    StartBrowserEngine {
        target: runspindle_core::browser_effect_wire::Target,
    },
    #[cfg(feature = "artifact-store")]
    BrowserEngine {
        workflow_id: String,
    },
    #[cfg(feature = "artifact-store")]
    ReconcileBrowserEngine {
        workflow_id: String,
        target: runspindle_core::browser_effect_wire::Target,
    },
    #[cfg(feature = "verified-authority")]
    StartIntent {
        wire: String,
    },
    #[cfg(feature = "verified-authority")]
    AdmitIntentBatch {
        wire: String,
    },
    #[cfg(feature = "verified-authority")]
    IntentReceipt {
        wire: String,
    },
    #[cfg(feature = "verified-authority")]
    AdmitIntent {
        wire: String,
    },
    #[cfg(feature = "verified-authority")]
    Intent {
        workflow_id: String,
    },
    #[cfg(feature = "verified-authority")]
    StartAuthenticated {
        registry_id: String,
    },
    #[cfg(feature = "verified-authority")]
    AdmitAuthenticated {
        registry_id: String,
        wire: String,
    },
    #[cfg(feature = "verified-authority")]
    AuthenticatedRegistry {
        registry_id: String,
    },
    #[cfg(feature = "verified-authority")]
    AuthenticatedOperation {
        job_id: String,
    },
    #[cfg(feature = "verified-authority")]
    CancelAuthenticated {
        job_id: String,
        wire: String,
    },
    #[cfg(feature = "verified-authority")]
    StartScoped {
        registry_id: String,
    },
    #[cfg(feature = "verified-authority")]
    AdmitScoped {
        registry_id: String,
        wire: String,
    },
    #[cfg(feature = "verified-authority")]
    ScopedRegistry {
        registry_id: String,
    },
    #[cfg(feature = "verified-authority")]
    ScopedOperation {
        job_id: String,
    },
    #[cfg(feature = "verified-authority")]
    CancelScoped {
        job_id: String,
        wire: String,
    },
    #[cfg(feature = "delivery-runtime")]
    Deliver {
        workflow_id: String,
        request: DeliveryRequest,
    },
    #[cfg(feature = "delivery-runtime")]
    Delivery {
        workflow_id: String,
    },
    #[cfg(feature = "host-runtime")]
    StartHost {
        registry_id: String,
    },
    #[cfg(feature = "host-runtime")]
    AdmitHost {
        #[serde(deserialize_with = "host_registry::registry_id")]
        registry_id: String,
        #[serde(deserialize_with = "host_registry::run_id")]
        run_id: uuid::Uuid,
        request: HostRequest,
    },
    #[cfg(feature = "host-runtime")]
    HostRegistry {
        #[serde(deserialize_with = "host_registry::registry_id")]
        registry_id: String,
        #[serde(deserialize_with = "host_registry::run_id")]
        run_id: uuid::Uuid,
    },
    #[cfg(feature = "host-runtime")]
    Native {
        job_id: String,
    },
    #[cfg(feature = "host-runtime")]
    CancelNative {
        job_id: String,
        binding: Binding,
    },
    Start {
        registry_id: String,
    },
    Admit {
        registry_id: String,
        admission: Admission,
    },
    Registry {
        registry_id: String,
    },
    Operation {
        job_id: String,
    },
    Cancel {
        job_id: String,
        binding: Binding,
    },
    History {
        workflow_id: String,
    },
}
#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args: Vec<String> = std::env::args().collect();
    #[cfg(feature = "verified-authority")]
    if args.get(1).map(String::as_str) == Some("synthetic-issuer") {
        return synthetic_authority::run(
            std::path::Path::new(args.get(2).map(String::as_str).unwrap_or("")),
            std::path::Path::new(args.get(3).map(String::as_str).unwrap_or("")),
        );
    }
    #[cfg(feature = "verified-authority")]
    if args.get(1).map(String::as_str) == Some("intent-batch") {
        anyhow::ensure!(args.len() == 2, "intent conformance takes no configuration");
        let mut bytes = Vec::new();
        std::io::stdin().take(1_048_577).read_to_end(&mut bytes)?;
        let value = runspindle_core::intent::IntentBatch::decode(&bytes)?;
        println!(
            "{}",
            serde_json::json!({"wire":String::from_utf8(value.encode()?)?,"workflow_id":runspindle_core::intent_runtime::workflow_id(value.intents.last().expect("validated"))?})
        );
        return Ok(());
    }
    #[cfg(feature = "verified-authority")]
    if args.get(1).map(String::as_str) == Some("intent") {
        let mut bytes = Vec::new();
        std::io::stdin().take(1_048_577).read_to_end(&mut bytes)?;
        let value = runspindle_core::intent::IntentAdmission::decode(&bytes)?;
        println!(
            "{}",
            serde_json::json!({"wire":String::from_utf8(value.encode()?)?,"workflow_id":runspindle_core::intent_runtime::workflow_id(&value)?})
        );
        return Ok(());
    }
    #[cfg(feature = "runtime-envelope")]
    if args.get(1).map(String::as_str) == Some("envelope") {
        use runspindle_core::envelope::{Envelope, Message};
        let mut bytes = Vec::new();
        std::io::stdin().take(1_048_577).read_to_end(&mut bytes)?;
        let e = Envelope::decode(&bytes)?;
        let (component, back) = match e.message()? {
            Message::Admission(a) => (
                serde_json::to_value(&a)?,
                Envelope::admission(e.message_id.clone(), &a)?,
            ),
            Message::Observation(o) => (
                serde_json::to_value(&o)?,
                Envelope::observation(e.message_id.clone(), &o)?,
            ),
            Message::Delivery(r) => (
                serde_json::to_value(&r)?,
                Envelope::delivery(e.message_id.clone(), &r)?,
            ),
            Message::Receipt(r) => (
                serde_json::to_value(&r)?,
                Envelope::receipt(e.message_id.clone(), &r)?,
            ),
        };
        println!(
            "{}",
            serde_json::json!({"component":component,"envelope":serde_json::from_slice::<serde_json::Value>(&back.encode()?)?})
        );
        return Ok(());
    }

    #[cfg(feature = "artifact-store")]
    if args.get(1).map(String::as_str) == Some("offline-smoke") {
        anyhow::ensure!(
            args.len() == 2,
            "offline smoke accepts no target or configuration"
        );
        println!("{}", smoke::run()?);
        return Ok(());
    }
    #[cfg(feature = "host-runtime")]
    if args.get(1).map(String::as_str) == Some("host-registry-capabilities") {
        anyhow::ensure!(args.len() == 2, "capability query accepts no configuration");
        println!("{}", host_registry::capabilities());
        return Ok(());
    }
    if args.get(1).map(String::as_str) == Some("replay") {
        let path = args
            .get(2)
            .ok_or_else(|| anyhow::anyhow!("history path required"))?;
        let history = temporalio_client::WorkflowHistory::from_json(&std::fs::read(path)?)?;
        let replay_options = WorkflowReplayerOptions::new()
            .register_workflow::<AdmissionRegistry>()?
            .register_workflow::<OperationWorkflow>()?;
        #[cfg(feature = "host-runtime")]
        let replay_options = replay_options
            .register_workflow::<NativeOperationWorkflow>()?
            .register_workflow::<HostAdmissionRegistry>()?;
        #[cfg(feature = "delivery-runtime")]
        let replay_options = replay_options.register_workflow::<DeliveryWorkflow>()?;
        #[cfg(feature = "verified-authority")]
        let replay_options = replay_options
            .register_workflow::<runspindle_core::authenticated::AuthenticatedRegistryV1>()?
            .register_workflow::<runspindle_core::authenticated::AuthenticatedOperationV1>()?
            .register_workflow::<runspindle_core::scoped_authenticated::ScopedRegistryV1>()?
            .register_workflow::<runspindle_core::scoped_authenticated::ScopedOperationV1>()?
            .register_workflow::<runspindle_core::intent_runtime::IntentWorkflowV1>()?;
        #[cfg(feature = "artifact-store")]
        let replay_options = replay_options
            .register_workflow::<runspindle_core::browser_runtime::BrowserWorkflow>()?
            .register_workflow::<runspindle_core::browser_runtime::BrowserEngineWorkflowV1>()?;
        let replayer = WorkflowReplayer::new(replay_options.build())?;
        replayer.replay_workflow(history).await?;
        println!(
            "{{\"status\":\"passed\",\"evidence_class\":\"isolated_integration\",\"check\":\"history_replay\"}}"
        );
        return Ok(());
    }
    #[cfg(feature = "delivery-runtime")]
    if args.get(1).map(String::as_str) == Some("artifact") {
        anyhow::ensure!(
            args.get(2).map(String::as_str) == Some("/effects"),
            "explicit synthetic /effects directory required"
        );
        let action = args
            .get(3)
            .ok_or_else(|| anyhow::anyhow!("artifact action required"))?;
        println!(
            "{}",
            artifact_command(std::path::Path::new("/effects"), action)?
        );
        return Ok(());
    }
    let mode = args.get(1).map(String::as_str).unwrap_or("");
    anyhow::ensure!(
        matches!(mode, "worker" | "client")
            || (cfg!(feature = "artifact-store")
                && matches!(
                    mode,
                    "browser-worker"
                        | "browser-worker-pinned-fixture"
                        | "browser-worker-chromium-fixture"
                ))
            || (cfg!(feature = "verified-authority")
                && matches!(
                    mode,
                    "authenticated-worker" | "scoped-worker" | "intent-worker"
                )),
        "expected worker, client or enabled authenticated-worker"
    );
    // Deliberately no environment profile/API key/credential discovery.
    let target = args
        .get(2)
        .map(String::as_str)
        .unwrap_or("http://temporal:7233");
    anyhow::ensure!(
        target == "http://temporal:7233",
        "development lane target must be explicit internal temporal:7233"
    );
    let command = (mode == "client")
        .then(|| read_client_command(args.get(3).map(String::as_str)))
        .transpose()?;
    let conn = Connection::connect(
        ConnectionOptions::new(target.parse::<url::Url>()?)
            .connect_timeout(Duration::from_secs(5))
            .build(),
    )
    .await?;
    let client = Client::new(conn, ClientOptions::new("default").build())?;
    #[cfg(feature = "verified-authority")]
    if mode == "authenticated-worker" {
        use runspindle_core::authenticated::*;
        let runtime = Runtime::from_current_tokio(Default::default())?;
        // Missing/unreadable configuration yields a deny-only worker, never a
        // fallback to development script authorization.
        let helper = args
            .get(4)
            .and_then(|p| runspindle_core::authority::LocalHelper::read(p).ok());
        let mut options = WorkerOptions::new(runspindle_core::authenticated::QUEUE)
            .register_workflow::<AuthenticatedRegistryV1>()?
            .register_workflow::<AuthenticatedOperationV1>()?
            .register_activities(AuthenticatedPorts {
                helper,
                script_directory: args.get(3).map(PathBuf::from),
            })
            .build();
        if let Some(point) = args.get(5) {
            options.worker_interceptor(admission_checkpoints::Checkpoint::exact(
                args.get(3)
                    .map(PathBuf::from)
                    .ok_or_else(|| anyhow::anyhow!("synthetic directory required"))?,
                point.clone(),
                "AuthenticatedRegistryV1",
                args.get(6)
                    .cloned()
                    .ok_or_else(|| anyhow::anyhow!("exact workflow ID required"))?,
            )?);
        }
        Worker::new(&runtime, client, options)?
            .run_until(tokio::signal::ctrl_c())
            .await?;
        return Ok(());
    }
    #[cfg(feature = "verified-authority")]
    if mode == "scoped-worker" {
        use runspindle_core::{authenticated::AuthenticatedPorts, scoped_authenticated::*};
        let runtime = Runtime::from_current_tokio(Default::default())?;
        // Missing/unreadable configuration yields a deny-only worker, never a
        // fallback to development script authorization.
        let helper = args
            .get(4)
            .and_then(|p| runspindle_core::authority::LocalHelper::read(p).ok());
        let mut options = WorkerOptions::new(runspindle_core::scoped_authenticated::QUEUE)
            .register_workflow::<ScopedRegistryV1>()?
            .register_workflow::<ScopedOperationV1>()?
            .register_activities(AuthenticatedPorts {
                helper,
                script_directory: args.get(3).map(PathBuf::from),
            })
            .build();
        if let Some(point) = args.get(5) {
            options.worker_interceptor(admission_checkpoints::Checkpoint::exact(
                args.get(3)
                    .map(PathBuf::from)
                    .ok_or_else(|| anyhow::anyhow!("synthetic directory required"))?,
                point.clone(),
                "ScopedRegistryV1",
                args.get(6)
                    .cloned()
                    .ok_or_else(|| anyhow::anyhow!("exact workflow ID required"))?,
            )?);
        }
        Worker::new(&runtime, client, options)?
            .run_until(tokio::signal::ctrl_c())
            .await?;
        return Ok(());
    }
    #[cfg(feature = "verified-authority")]
    if mode == "intent-worker" {
        use runspindle_core::intent_runtime::*;
        let runtime = Runtime::from_current_tokio(Default::default())?;
        let helper = args
            .get(4)
            .and_then(|p| runspindle_core::authority::LocalHelper::read(p).ok());
        let mut options = WorkerOptions::new(runspindle_core::intent_runtime::QUEUE)
            .register_workflow::<IntentWorkflowV1>()?
            .register_activities(IntentPorts {
                helper,
                script_directory: args.get(3).map(PathBuf::from),
            })
            .build();
        if let Some(point) = args.get(5) {
            options.worker_interceptor(admission_checkpoints::Checkpoint::exact(
                args.get(3)
                    .map(PathBuf::from)
                    .ok_or_else(|| anyhow::anyhow!("synthetic directory required"))?,
                point.clone(),
                "IntentWorkflowV1",
                args.get(6)
                    .cloned()
                    .ok_or_else(|| anyhow::anyhow!("exact workflow ID required"))?,
            )?);
        }
        Worker::new(&runtime, client, options)?
            .run_until(tokio::signal::ctrl_c())
            .await?;
        return Ok(());
    }
    #[cfg(feature = "artifact-store")]
    if matches!(
        mode,
        "browser-worker" | "browser-worker-pinned-fixture" | "browser-worker-chromium-fixture"
    ) {
        use runspindle_core::browser_runtime::{
            BrowserEngineWorkflowV1, BrowserPorts, BrowserWorkflow,
        };
        anyhow::ensure!(
            args.len() <= 4 && args.get(3).is_none_or(|p| p == "/effects"),
            "explicit synthetic /effects directory required"
        );
        let runtime = Runtime::from_current_tokio(Default::default())?;
        let options = if mode == "browser-worker-chromium-fixture" {
            WorkerOptions::new(runspindle_core::browser_runtime::ENGINE_QUEUE)
                .register_workflow::<BrowserEngineWorkflowV1>()?
        } else {
            WorkerOptions::new(runspindle_core::browser_runtime::QUEUE)
                .register_workflow::<BrowserWorkflow>()?
        };
        let options = options
            .register_activities(BrowserPorts {
                directory: args.get(3).map(PathBuf::from),
                pinned_fixture: mode == "browser-worker-pinned-fixture",
                chromium_fixture: mode == "browser-worker-chromium-fixture",
            })
            .build();
        Worker::new(&runtime, client, options)?
            .run_until(tokio::signal::ctrl_c())
            .await?;
        return Ok(());
    }
    if mode == "worker" {
        let runtime = Runtime::from_current_tokio(Default::default())?;
        let script_directory = args.get(3).map(PathBuf::from);
        let options = WorkerOptions::new(QUEUE)
            .register_workflow::<AdmissionRegistry>()?
            .register_workflow::<OperationWorkflow>()?
            .register_activities(Ports {
                script_directory: script_directory.clone(),
            });
        #[cfg(feature = "host-runtime")]
        let options = options
            .register_workflow::<NativeOperationWorkflow>()?
            .register_workflow::<HostAdmissionRegistry>()?
            .register_activities(HostPorts {
                directory: script_directory,
            });
        #[cfg(feature = "delivery-runtime")]
        let options = options
            .register_workflow::<DeliveryWorkflow>()?
            .register_activities(DeliveryPorts {
                directory: args.get(3).map(PathBuf::from),
            });
        let mut options = options.build();
        if let Some(point) = args.get(4) {
            options.worker_interceptor(admission_checkpoints::Checkpoint::new(
                args.get(3)
                    .map(PathBuf::from)
                    .ok_or_else(|| anyhow::anyhow!("synthetic directory required"))?,
                point.clone(),
            )?);
        }
        Worker::new(&runtime, client, options)?
            .run_until(tokio::signal::ctrl_c())
            .await?;
        return Ok(());
    }
    let result = execute_client_command(
        &client,
        command.ok_or_else(|| anyhow::anyhow!("client command required"))?,
    )
    .await?;
    if let Some(point) = args.get(4) {
        anyhow::ensure!(
            point == "before_reply" && args.get(3).is_some(),
            "unsupported client checkpoint"
        );
        anyhow::ensure!(
            result.get("status").and_then(|v| v.as_str()) == Some("admitted"),
            "admitted reply required"
        );
        std::process::exit(96);
    }
    println!("{}", serde_json::to_string(&result)?);
    Ok(())
}

fn read_client_command(path: Option<&str>) -> anyhow::Result<Command> {
    let mut input = String::new();
    if let Some(path) = path {
        std::fs::File::open(path)?
            .take(1_048_577)
            .read_to_string(&mut input)?;
    } else {
        std::io::stdin()
            .take(1_048_577)
            .read_to_string(&mut input)?;
    }
    anyhow::ensure!(input.len() <= 1_048_576, "oversized input");
    Ok(serde_json::from_str(&input)?)
}

async fn execute_client_command(
    client: &Client,
    command: Command,
) -> anyhow::Result<serde_json::Value> {
    let result = match command {
        #[cfg(feature = "artifact-store")]
        Command::StartBrowser { target } => {
            use runspindle_core::browser_runtime::{workflow_id, BrowserWorkflow};
            let id = workflow_id(&target)?;
            let options =
                WorkflowStartOptions::new(runspindle_core::browser_runtime::QUEUE, id.clone())
                    .id_reuse_policy(temporalio_client::WorkflowIdReusePolicy::RejectDuplicate)
                    .id_conflict_policy(temporalio_client::WorkflowIdConflictPolicy::Fail)
                    .execution_timeout(Duration::from_secs(600))
                    .build();
            let h = client
                .start_workflow(BrowserWorkflow::run, target, options)
                .await?;
            serde_json::json!({"workflow_id":id,"run_id":h.run_id()})
        }
        #[cfg(feature = "artifact-store")]
        Command::Browser { workflow_id } => serde_json::to_value(
            client
                .get_workflow_handle::<runspindle_core::browser_runtime::BrowserWorkflow>(
                    workflow_id,
                )
                .query(
                    runspindle_core::browser_runtime::BrowserWorkflow::snapshot,
                    (),
                    Default::default(),
                )
                .await?,
        )?,
        #[cfg(feature = "artifact-store")]
        Command::ReconcileBrowser {
            workflow_id,
            target,
        } => {
            anyhow::ensure!(
                workflow_id == runspindle_core::browser_runtime::workflow_id(&target)?,
                "browser workflow identity mismatch"
            );
            serde_json::json!({"accepted":client.get_workflow_handle::<runspindle_core::browser_runtime::BrowserWorkflow>(workflow_id).execute_update(runspindle_core::browser_runtime::BrowserWorkflow::request_reconcile,target,Default::default()).await?})
        }

        #[cfg(feature = "artifact-store")]
        Command::StartBrowserEngine { target } => {
            use runspindle_core::browser_runtime::{engine_workflow_id, BrowserEngineWorkflowV1};
            let id = engine_workflow_id(&target)?;
            let options = WorkflowStartOptions::new(
                runspindle_core::browser_runtime::ENGINE_QUEUE,
                id.clone(),
            )
            .id_reuse_policy(temporalio_client::WorkflowIdReusePolicy::RejectDuplicate)
            .id_conflict_policy(temporalio_client::WorkflowIdConflictPolicy::Fail)
            .execution_timeout(Duration::from_secs(600))
            .build();
            let h = client
                .start_workflow(BrowserEngineWorkflowV1::run, target, options)
                .await?;
            serde_json::json!({"workflow_id":id,"run_id":h.run_id()})
        }
        #[cfg(feature = "artifact-store")]
        Command::BrowserEngine { workflow_id } => serde_json::to_value(
            client
                .get_workflow_handle::<runspindle_core::browser_runtime::BrowserEngineWorkflowV1>(
                    workflow_id,
                )
                .query(
                    runspindle_core::browser_runtime::BrowserEngineWorkflowV1::snapshot,
                    (),
                    Default::default(),
                )
                .await?,
        )?,
        #[cfg(feature = "artifact-store")]
        Command::ReconcileBrowserEngine {
            workflow_id,
            target,
        } => {
            anyhow::ensure!(
                workflow_id == runspindle_core::browser_runtime::engine_workflow_id(&target)?,
                "browser workflow identity mismatch"
            );
            serde_json::json!({"accepted":client.get_workflow_handle::<runspindle_core::browser_runtime::BrowserEngineWorkflowV1>(workflow_id).execute_update(runspindle_core::browser_runtime::BrowserEngineWorkflowV1::request_reconcile,target,Default::default()).await?})
        }

        #[cfg(feature = "verified-authority")]
        Command::StartAuthenticated { registry_id } => {
            use runspindle_core::authenticated::*;
            anyhow::ensure!(valid_id(&registry_id), "invalid registry");
            let h = client
                .start_workflow(
                    AuthenticatedRegistryV1::run,
                    (),
                    admission_start_options(runspindle_core::authenticated::QUEUE, registry_id),
                )
                .await?;
            serde_json::json!({"status":"started","run_id":h.run_id()})
        }
        #[cfg(feature = "verified-authority")]
        Command::AdmitAuthenticated { registry_id, wire } => serde_json::to_value(
            client
                .get_workflow_handle::<runspindle_core::authenticated::AuthenticatedRegistryV1>(
                    registry_id,
                )
                .execute_update(
                    runspindle_core::authenticated::AuthenticatedRegistryV1::admit,
                    wire,
                    Default::default(),
                )
                .await?,
        )?,
        #[cfg(feature = "verified-authority")]
        Command::AuthenticatedRegistry { registry_id } => serde_json::to_value(
            client
                .get_workflow_handle::<runspindle_core::authenticated::AuthenticatedRegistryV1>(
                    registry_id,
                )
                .query(
                    runspindle_core::authenticated::AuthenticatedRegistryV1::snapshot,
                    (),
                    Default::default(),
                )
                .await?,
        )?,
        #[cfg(feature = "verified-authority")]
        Command::AuthenticatedOperation { job_id } => serde_json::to_value(
            client
                .get_workflow_handle::<runspindle_core::authenticated::AuthenticatedOperationV1>(
                    job_id,
                )
                .query(
                    runspindle_core::authenticated::AuthenticatedOperationV1::snapshot,
                    (),
                    Default::default(),
                )
                .await?,
        )?,
        #[cfg(feature = "verified-authority")]
        Command::CancelAuthenticated { job_id, wire } => {
            serde_json::json!({"accepted":client.get_workflow_handle::<runspindle_core::authenticated::AuthenticatedOperationV1>(job_id).execute_update(runspindle_core::authenticated::AuthenticatedOperationV1::request_cancel,wire,Default::default()).await?})
        }
        #[cfg(feature = "verified-authority")]
        Command::StartIntent { wire } => {
            use runspindle_core::intent_runtime::*;
            let value = runspindle_core::intent::IntentAdmission::decode(wire.as_bytes())?;
            let id = workflow_id(&value)?;
            let h = client
                .start_workflow(
                    IntentWorkflowV1::run,
                    (),
                    admission_start_options(runspindle_core::intent_runtime::QUEUE, id.clone()),
                )
                .await?;
            serde_json::json!({"status":"started_intake_only","workflow_id":id,"run_id":h.run_id()})
        }
        #[cfg(feature = "verified-authority")]
        Command::AdmitIntent { wire } => {
            use runspindle_core::intent_runtime::*;
            let value = runspindle_core::intent::IntentAdmission::decode(wire.as_bytes())?;
            serde_json::json!({"status":client.get_workflow_handle::<IntentWorkflowV1>(workflow_id(&value)?).execute_update(IntentWorkflowV1::admit,wire,Default::default()).await?})
        }
        #[cfg(feature = "verified-authority")]
        Command::AdmitIntentBatch { wire } => {
            use runspindle_core::{intent::IntentBatch, intent_runtime::*};
            let batch = IntentBatch::decode(wire.as_bytes())?;
            let last = batch.intents.last().expect("validated");
            let id = workflow_id(last)?;
            let status = client
                .get_workflow_handle::<IntentWorkflowV1>(id.clone())
                .execute_update(
                    IntentWorkflowV1::admit_batch,
                    wire.clone(),
                    Default::default(),
                )
                .await?;
            serde_json::json!({"status":status,"workflow_id":id,"revision":last.event.revision,"batch_sha256":runspindle_core::intent::digest(wire.as_bytes())})
        }
        #[cfg(feature = "verified-authority")]
        Command::IntentReceipt { wire } => {
            use runspindle_core::{intent::IntentBatch, intent_runtime::*};
            let batch = IntentBatch::decode(wire.as_bytes())?;
            let last = batch.intents.last().expect("validated");
            let id = workflow_id(last)?;
            let snapshot = client
                .get_workflow_handle::<IntentWorkflowV1>(id.clone())
                .query(IntentWorkflowV1::snapshot, (), Default::default())
                .await?;
            let retained = snapshot.state.history.starts_with(&batch.intents);
            serde_json::json!({"status":if retained{"retained"}else{"not_retained"},"workflow_id":id,"revision":last.event.revision,"batch_sha256":runspindle_core::intent::digest(wire.as_bytes())})
        }
        #[cfg(feature = "verified-authority")]
        Command::Intent { workflow_id } => serde_json::to_value(
            client
                .get_workflow_handle::<runspindle_core::intent_runtime::IntentWorkflowV1>(
                    workflow_id,
                )
                .query(
                    runspindle_core::intent_runtime::IntentWorkflowV1::snapshot,
                    (),
                    Default::default(),
                )
                .await?,
        )?,
        #[cfg(feature = "verified-authority")]
        Command::StartScoped { registry_id } => {
            use runspindle_core::scoped_authenticated::*;
            anyhow::ensure!(valid_id(&registry_id), "invalid registry");
            let h = client
                .start_workflow(
                    ScopedRegistryV1::run,
                    (),
                    admission_start_options(
                        runspindle_core::scoped_authenticated::QUEUE,
                        registry_id,
                    ),
                )
                .await?;
            serde_json::json!({"status":"started","run_id":h.run_id()})
        }
        #[cfg(feature = "verified-authority")]
        Command::AdmitScoped { registry_id, wire } => serde_json::to_value(
            client
                .get_workflow_handle::<runspindle_core::scoped_authenticated::ScopedRegistryV1>(
                    registry_id,
                )
                .execute_update(
                    runspindle_core::scoped_authenticated::ScopedRegistryV1::admit,
                    wire,
                    Default::default(),
                )
                .await?,
        )?,
        #[cfg(feature = "verified-authority")]
        Command::ScopedRegistry { registry_id } => serde_json::to_value(
            client
                .get_workflow_handle::<runspindle_core::scoped_authenticated::ScopedRegistryV1>(
                    registry_id,
                )
                .query(
                    runspindle_core::scoped_authenticated::ScopedRegistryV1::snapshot,
                    (),
                    Default::default(),
                )
                .await?,
        )?,
        #[cfg(feature = "verified-authority")]
        Command::ScopedOperation { job_id } => serde_json::to_value(
            client
                .get_workflow_handle::<runspindle_core::scoped_authenticated::ScopedOperationV1>(
                    job_id,
                )
                .query(
                    runspindle_core::scoped_authenticated::ScopedOperationV1::snapshot,
                    (),
                    Default::default(),
                )
                .await?,
        )?,
        #[cfg(feature = "verified-authority")]
        Command::CancelScoped { job_id, wire } => {
            serde_json::json!({"accepted":client.get_workflow_handle::<runspindle_core::scoped_authenticated::ScopedOperationV1>(job_id).execute_update(runspindle_core::scoped_authenticated::ScopedOperationV1::request_cancel,wire,Default::default()).await?})
        }
        #[cfg(feature = "delivery-runtime")]
        Command::Deliver {
            workflow_id,
            request,
        } => {
            anyhow::ensure!(
                valid_id(&workflow_id) && request.valid(),
                "invalid delivery workflow request"
            );
            let h = client
                .start_workflow(
                    DeliveryWorkflow::run,
                    request,
                    WorkflowStartOptions::new(QUEUE, workflow_id.clone()).build(),
                )
                .await?;
            serde_json::json!({"workflow_id":workflow_id,"run_id":h.run_id()})
        }
        #[cfg(feature = "delivery-runtime")]
        Command::Delivery { workflow_id } => serde_json::to_value(
            client
                .get_workflow_handle::<DeliveryWorkflow>(workflow_id)
                .query(DeliveryWorkflow::snapshot, (), Default::default())
                .await?,
        )?,
        #[cfg(feature = "host-runtime")]
        Command::StartHost { registry_id } => {
            anyhow::ensure!(valid_id(&registry_id), "invalid registry");
            let h = client
                .start_workflow(
                    HostAdmissionRegistry::run,
                    (),
                    admission_start_options(QUEUE, registry_id),
                )
                .await?;
            serde_json::json!({"status":"started","run_id":h.run_id()})
        }
        #[cfg(feature = "host-runtime")]
        Command::AdmitHost {
            registry_id,
            run_id,
            request,
        } => serde_json::to_value(
            host_registry::admit(host_registry::handle(client, registry_id, run_id), request)
                .await?,
        )?,
        #[cfg(feature = "host-runtime")]
        Command::HostRegistry {
            registry_id,
            run_id,
        } => serde_json::to_value(
            host_registry::handle(client, registry_id, run_id)
                .query(HostAdmissionRegistry::snapshot, (), Default::default())
                .await?,
        )?,
        #[cfg(feature = "host-runtime")]
        Command::Native { job_id } => serde_json::to_value(
            client
                .get_workflow_handle::<NativeOperationWorkflow>(job_id)
                .query(NativeOperationWorkflow::snapshot, (), Default::default())
                .await?,
        )?,
        #[cfg(feature = "host-runtime")]
        Command::CancelNative { job_id, binding } => {
            serde_json::json!({"accepted":client.get_workflow_handle::<NativeOperationWorkflow>(job_id).execute_update(NativeOperationWorkflow::request_cancel,binding,Default::default()).await?})
        }
        Command::Start { registry_id } => {
            anyhow::ensure!(valid_id(&registry_id), "invalid registry id");
            let h = client
                .start_workflow(
                    AdmissionRegistry::run,
                    (),
                    admission_start_options(QUEUE, registry_id),
                )
                .await?;
            serde_json::json!({"status":"started", "run_id":h.run_id()})
        }
        Command::Admit {
            registry_id,
            admission,
        } => {
            anyhow::ensure!(valid_id(&registry_id), "invalid registry id");
            serde_json::to_value(
                client
                    .get_workflow_handle::<AdmissionRegistry>(registry_id)
                    .execute_update(AdmissionRegistry::admit, admission, Default::default())
                    .await?,
            )?
        }
        Command::Registry { registry_id } => serde_json::to_value(
            client
                .get_workflow_handle::<AdmissionRegistry>(registry_id)
                .query(AdmissionRegistry::snapshot, (), Default::default())
                .await?,
        )?,
        Command::Operation { job_id } => serde_json::to_value(
            client
                .get_workflow_handle::<OperationWorkflow>(job_id)
                .query(OperationWorkflow::snapshot, (), Default::default())
                .await?,
        )?,
        Command::Cancel { job_id, binding } => {
            serde_json::json!({"accepted":client.get_workflow_handle::<OperationWorkflow>(job_id)
            .execute_update(OperationWorkflow::request_cancel, binding, Default::default()).await?})
        }
        Command::History { workflow_id } => {
            let bytes = client
                .get_workflow_handle::<temporalio_client::UntypedWorkflow>(workflow_id)
                .fetch_history(Default::default())
                .to_json()
                .await?;
            serde_json::from_slice(&bytes)?
        }
    };
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::admission_start_options;
    use temporalio_client::{WorkflowIdConflictPolicy, WorkflowIdReusePolicy};

    #[test]
    fn admission_start_preserves_retained_workflow_ids() {
        let options = admission_start_options("admission-test-queue", "test-registry".into());
        assert_eq!(options.task_queue, "admission-test-queue");
        assert_eq!(options.workflow_id, "test-registry");
        assert_eq!(options.id_conflict_policy, WorkflowIdConflictPolicy::Fail);
        assert_eq!(
            options.id_reuse_policy,
            WorkflowIdReusePolicy::RejectDuplicate
        );
    }
}
