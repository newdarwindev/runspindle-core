use runspindle_core::integration::HostAdmissionRegistry;
use serde::{de::Error, Deserialize, Deserializer};
use temporalio_client::{Client, NamespacedClient, WorkflowExecutionInfo, WorkflowHandle};
use uuid::Uuid;

pub(super) fn capabilities() -> serde_json::Value {
    serde_json::json!({
        "version": "runspindle.host-registry-capabilities.v1",
        "admit_host": "pinned-run-id-v1",
        "host_registry": "pinned-run-id-v1"
    })
}

pub(super) fn registry_id<'de, D: Deserializer<'de>>(input: D) -> Result<String, D::Error> {
    let id = String::deserialize(input)?;
    if !runspindle_core::runtime::valid_id(&id) {
        return Err(D::Error::custom("invalid Host registry ID"));
    }
    Ok(id)
}

pub(super) fn run_id<'de, D: Deserializer<'de>>(input: D) -> Result<Uuid, D::Error> {
    let text = String::deserialize(input)?;
    let id = Uuid::parse_str(&text).map_err(D::Error::custom)?;
    if id.is_nil() || id.hyphenated().to_string() != text {
        return Err(D::Error::custom(
            "expected canonical non-nil Host registry run ID",
        ));
    }
    Ok(id)
}

pub(super) fn handle(
    client: &Client,
    registry_id: String,
    run_id: Uuid,
) -> WorkflowHandle<Client, HostAdmissionRegistry> {
    WorkflowHandle::new(
        client.clone(),
        WorkflowExecutionInfo::builder()
            .namespace(client.namespace())
            .workflow_id(registry_id)
            .run_id(run_id.to_string())
            .build(),
    )
}

pub(super) async fn admit(
    handle: WorkflowHandle<Client, HostAdmissionRegistry>,
    request: runspindle_core::integration::HostRequest,
) -> anyhow::Result<runspindle_core::runtime::AdmissionReply> {
    let update = handle
        .start_update(HostAdmissionRegistry::admit, request, Default::default())
        .await?;
    // The SDK prefers an update response's nonempty run ID when polling for its outcome.
    anyhow::ensure!(
        update.workflow_run_id() == handle.run_id(),
        "Host registry update response changed the original run ID"
    );
    Ok(update.get_result(Default::default()).await?)
}

#[cfg(test)]
mod tests;
