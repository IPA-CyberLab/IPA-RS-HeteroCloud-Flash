use std::{
    collections::BTreeMap,
    env,
    process::ExitCode,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use anyhow::{Context, Result};
use axum::{
    Json, Router,
    extract::{
        Path, Query, State,
        ws::{Message, WebSocket, WebSocketUpgrade},
    },
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
    routing::{delete, get, post, put},
};
use futures_util::{SinkExt, StreamExt, io::AsyncReadExt as FuturesAsyncReadExt};
use heterocloud_flash::{
    PROVIDER_DELETE_ACTION, PROVIDER_EXEC_ACTION, PROVIDER_GET_LOGS_ACTION,
    PROVIDER_GPU_ACCESS_UPDATE_ACTION, PROVIDER_GPU_CATALOG_LIST_ACTION,
    PROVIDER_GPU_TYPES_LIST_ACTION, PROVIDER_LIST_CONTAINERS_ACTION, PROVIDER_RECONCILE_ACTION,
    PROVIDER_STATUS_GET_ACTION, PROVIDER_USAGE_LIST_ACTION, RUNTIME_CLASS_NAME,
    auth::{AuthError, ProviderAuthenticator, ProviderClaims},
    crd::{
        FlashGpuDevice, FlashGpuVisibility, FlashService, FlashServicePhase, FlashServicePolicy,
        FlashServiceSpec, FlashServiceStatus, FlashUsageRecord, FlashWeeklyUsage,
        MAX_WEEKLY_CPU_MILLICORE_SECONDS, MAX_WEEKLY_GPU_SECONDS, MAX_WEEKLY_MEMORY_MIB_SECONDS,
    },
    domain::FlashSpec,
    gpu_scheduler::{gpu_device_available, validate_gpu_inventory_models, visible_gpu_catalog},
    reconcile::{PlacementConfig, PlacementVerdict, projected_weekly_usage, utc_week_start},
    workload_runtime_class,
};
use k8s_openapi::api::core::v1::{Pod, Secret};
use kube::{
    Api, Client, Resource,
    api::{AttachParams, DeleteParams, ListParams, LogParams, Patch, PatchParams, TerminalSize},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    sync::{OwnedSemaphorePermit, Semaphore},
    time,
};
use tracing::info;
use tracing_subscriber::EnvFilter;
use uuid::Uuid;

const FIELD_MANAGER: &str = "heterocloud-flash-provider";
const GPU_ACCESS_FIELD_MANAGER: &str = "heterocloud-owner-api";
const MAX_EXEC_SESSION_SECONDS: u64 = 1_800;
const MAX_SSH_SESSION_SECONDS: u64 = 28_800;
const MAX_SSH_COMMAND_BYTES: usize = 16 * 1024;
// gVisor's loopback belongs to the sandbox and is not reachable via kubelet's
// port-forward socket. Start the relay inside the existing workload instead.
const SSH_FORWARD_SCRIPT: &str = r#"if command -v nc >/dev/null 2>&1; then
  exec nc 127.0.0.1 "$1"
elif command -v python3 >/dev/null 2>&1; then
  exec python3 -c 'import os,select,socket,sys
s=socket.create_connection(("127.0.0.1",int(sys.argv[1])),5)
inputs=[s,sys.stdin.buffer]
while inputs:
 for item in select.select(inputs,[],[])[0]:
  if item is s:
   data=s.recv(65536)
   if not data: sys.exit(0)
   sys.stdout.buffer.write(data); sys.stdout.buffer.flush()
  else:
   data=os.read(0,65536)
   if data: s.sendall(data)
   else: inputs.remove(item); s.shutdown(socket.SHUT_WR)' "$1"
elif command -v bash >/dev/null 2>&1; then
  exec bash -c 'exec 3<>/dev/tcp/127.0.0.1/"$1" || exit 1; cat <&3 & reader=$!; cat >&3; wait "$reader"' flash-ssh-forward "$1"
else
  echo 'SSH port forwarding requires nc, python3, or bash in the container' >&2
  exit 127
fi"#;
const MAX_LOG_BYTES: usize = 256 * 1024;
const MAX_LOG_LINES: i64 = 500;
const LOG_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_EXEC_MESSAGE_BYTES: usize = 64 * 1024;
const EXEC_SHUTDOWN_GRACE_SECONDS: u64 = 2;
const EXEC_SHELL_SCRIPT: &str = "export TERM=xterm-256color COLORTERM=truecolor LANG=C.UTF-8 LC_ALL=C.UTF-8 HOME=/root NPM_CONFIG_PREFIX=/root/.local PATH=/root/.local/bin:$PATH; mkdir -p /root/.local/bin; cd /root || cd /; exec /bin/sh";

#[derive(Clone)]
struct AppState {
    client: Client,
    namespace: String,
    services: Api<FlashService>,
    usage_records: Api<FlashUsageRecord>,
    gpu_devices: Api<FlashGpuDevice>,
    pods: Api<Pod>,
    authenticator: ProviderAuthenticator,
    exec_sessions: Arc<Semaphore>,
    draining: Arc<AtomicBool>,
    public_domain: Option<String>,
    backup_snapshot_class: String,
    placement: Option<PlacementConfig>,
    placement_slots: Arc<Semaphore>,
}

#[tokio::main]
async fn main() -> ExitCode {
    install_crypto_provider();
    tracing_subscriber::fmt()
        .json()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();
    match run().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            tracing::error!(error = ?error, "flash-api stopped");
            ExitCode::FAILURE
        }
    }
}

async fn run() -> Result<()> {
    let bind_addr = env::var("FLASH_API_BIND_ADDR").unwrap_or_else(|_| "0.0.0.0:8080".into());
    let namespace = required("FLASH_WORKLOAD_NAMESPACE")?;
    let authenticator = ProviderAuthenticator::from_public_keys_json(
        required("HETEROCLOUD_PROVIDER_ISSUER")?,
        required("HETEROCLOUD_PROVIDER_AUDIENCE")?,
        &required("HETEROCLOUD_PROVIDER_PUBLIC_KEYS_JSON")?,
    )
    .context("configure provider authentication")?;
    let client = Client::try_default()
        .await
        .context("create Kubernetes client")?;
    let max_exec_sessions = env::var("FLASH_MAX_EXEC_SESSIONS")
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(32)
        .clamp(1, 256);
    let state = Arc::new(AppState {
        client: client.clone(),
        namespace: namespace.clone(),
        services: Api::namespaced(client.clone(), &namespace),
        usage_records: Api::namespaced(client.clone(), &namespace),
        gpu_devices: Api::all(client.clone()),
        pods: Api::namespaced(client, &namespace),
        authenticator,
        exec_sessions: Arc::new(Semaphore::new(max_exec_sessions)),
        draining: Arc::new(AtomicBool::new(false)),
        public_domain: env::var("FLASH_PUBLIC_DOMAIN")
            .ok()
            .filter(|s| !s.is_empty()),
        backup_snapshot_class: env::var("FLASH_BACKUP_SNAPSHOT_CLASS").unwrap_or_default(),
        placement: env::var_os("FLASH_CAPACITY_ENDPOINT")
            .map(|_| PlacementConfig::from_env())
            .transpose()?,
        placement_slots: Arc::new(Semaphore::new(4)),
    });
    let app = app_router(Arc::clone(&state));
    let listener = TcpListener::bind(&bind_addr)
        .await
        .with_context(|| format!("bind Flash provider API to {bind_addr}"))?;
    info!(%bind_addr, %namespace, "HeteroCloud Flash provider API ready");
    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal(Arc::clone(&state)))
        .await
        .context("serve Flash provider API")?;
    // Upgraded WebSockets are independent tasks. Finishing the HTTP server
    // alone would drop their Tokio runtime and disconnect live shells.
    wait_for_exec_sessions(&state.exec_sessions, u32::try_from(max_exec_sessions)?).await
}

async fn wait_for_exec_sessions(sessions: &Arc<Semaphore>, maximum: u32) -> Result<()> {
    let _all = Arc::clone(sessions)
        .acquire_many_owned(maximum)
        .await
        .context("wait for existing exec sessions during shutdown")?;
    Ok(())
}

fn app_router(state: Arc<AppState>) -> Router {
    Router::new()
        .route("/health/live", get(live))
        .route("/health/ready", get(ready))
        .route("/internal/v1/gpu-types", get(list_gpu_types))
        .route("/internal/v1/gpus", get(list_gpu_inventory))
        .route("/internal/v1/gpus/access", put(update_gpu_access))
        .route("/internal/v1/usage", get(list_usage))
        .route(
            "/internal/v1/organizations/{organization_id}/backup-destinations/{id}",
            get(get_backup_destination).put(put_backup_destination),
        )
        .route(
            "/internal/v1/service-instances/{id}/backup-source",
            get(get_backup_source),
        )
        .route(
            "/internal/v1/service-instances/{id}/backups",
            post(create_backup),
        )
        .route(
            "/internal/v1/service-instances/{id}/backups/{backup_id}",
            get(get_backup).delete(delete_backup),
        )
        .route(
            "/internal/v1/service-instances/{id}/backups/{backup_id}/verify",
            post(verify_backup),
        )
        .route(
            "/internal/v1/service-instances/{id}/domains",
            get(list_custom_domains).post(add_custom_domain),
        )
        .route(
            "/internal/v1/service-instances/{id}/domains/{hostname}",
            delete(remove_custom_domain),
        )
        .route(
            "/internal/v1/service-instances/{service_instance_id}",
            put(reconcile).delete(remove).get(get_status),
        )
        .route(
            "/internal/v1/service-instances/{service_instance_id}/preflight",
            post(placement_preflight),
        )
        .route(
            "/internal/v1/service-instances/{service_instance_id}/load-balancer/secrets/{name}",
            put(put_load_balancer_secret).delete(delete_load_balancer_secret),
        )
        .route(
            "/internal/v1/service-instances/{service_instance_id}/containers",
            get(list_containers),
        )
        .route(
            "/internal/v1/service-instances/{service_instance_id}/logs",
            get(get_logs),
        )
        .route(
            "/internal/v1/service-instances/{service_instance_id}/exec",
            get(exec),
        )
        .route(
            "/internal/v1/service-instances/{service_instance_id}/ssh-exec",
            get(ssh_exec),
        )
        .route(
            "/internal/v1/service-instances/{service_instance_id}/ssh-forward",
            get(ssh_forward),
        )
        .with_state(state)
}

fn backup_error(error: heterocloud_flash::backups::BackupError) -> ApiError {
    use heterocloud_flash::backups::BackupError;
    match error {
        BackupError::NotFound => ApiError::NotFound,
        BackupError::Forbidden => ApiError::Forbidden,
        BackupError::Conflict(message) => ApiError::Conflict(message.into()),
        BackupError::Invalid(message) => ApiError::BadRequest(message.into()),
        BackupError::Disabled
        | BackupError::Unavailable
        | BackupError::Storage(_)
        | BackupError::Decode(_) => ApiError::NotReady,
    }
}

fn backup_destination_error(
    error: heterocloud_flash::backup_destinations::DestinationError,
) -> ApiError {
    use heterocloud_flash::backup_destinations::DestinationError;
    match error {
        DestinationError::Invalid => ApiError::BadRequest("Invalid backup destination".into()),
        DestinationError::Conflict => {
            ApiError::Conflict("Backup destination ownership or immutable settings conflict".into())
        }
        DestinationError::ProxyUnavailable
        | DestinationError::InvalidStorageClass
        | DestinationError::StorageUnavailable => ApiError::NotReady,
    }
}

fn backup_destination_scope(
    claims: &ProviderClaims,
    organization: Uuid,
    id: Uuid,
) -> Result<(), ApiError> {
    if organization.is_nil()
        || id.is_nil()
        || claims.organization_id != organization
        || claims.service_instance_id != id
        || claims.generation != 1
    {
        return Err(ApiError::Forbidden);
    }
    Ok(())
}

async fn put_backup_destination(
    State(state): State<Arc<AppState>>,
    Path((organization, id)): Path<(Uuid, Uuid)>,
    headers: HeaderMap,
    Json(input): Json<heterocloud_flash::backup_destinations::S3Destination>,
) -> Result<impl IntoResponse, ApiError> {
    let claims = state
        .authenticator
        .authenticate(&headers, "flash.backups.destination.write")?;
    backup_destination_scope(&claims, organization, id)?;
    let key_file = env::var("FLASH_BACKUP_S3_PROXY_KEY_FILE").map_err(|_| ApiError::NotReady)?;
    let key = std::fs::read(key_file).map_err(|_| ApiError::NotReady)?;
    let proxy = env::var("FLASH_BACKUP_S3_PROXY_URL").map_err(|_| ApiError::NotReady)?;
    let restore = env::var("FLASH_BACKUP_RESTORE_STORAGE_CLASS").map_err(|_| ApiError::NotReady)?;
    let verification =
        env::var("FLASH_BACKUP_VERIFY_STORAGE_CLASS").map_err(|_| ApiError::NotReady)?;
    let namespace =
        env::var("FLASH_BACKUP_STORAGE_NAMESPACE").unwrap_or_else(|_| "longhorn-system".into());
    let result = heterocloud_flash::backup_destinations::put(
        state.client.clone(),
        organization,
        id,
        &input,
        &proxy,
        &key,
        &namespace,
        &restore,
        &verification,
    )
    .await
    .map_err(backup_destination_error)?;
    Ok((StatusCode::ACCEPTED, Json(result)))
}

async fn get_backup_destination(
    State(state): State<Arc<AppState>>,
    Path((organization, id)): Path<(Uuid, Uuid)>,
    headers: HeaderMap,
) -> Result<Json<heterocloud_flash::backup_destinations::DestinationView>, ApiError> {
    let claims = state
        .authenticator
        .authenticate(&headers, "flash.backups.destination.get")?;
    backup_destination_scope(&claims, organization, id)?;
    let namespace =
        env::var("FLASH_BACKUP_STORAGE_NAMESPACE").unwrap_or_else(|_| "longhorn-system".into());
    Ok(Json(
        heterocloud_flash::backup_destinations::get(
            state.client.clone(),
            &namespace,
            organization,
            id,
        )
        .await
        .map_err(backup_destination_error)?,
    ))
}

async fn verify_backup(
    State(state): State<Arc<AppState>>,
    Path((id, backup_id)): Path<(Uuid, Uuid)>,
    headers: HeaderMap,
) -> Result<impl IntoResponse, ApiError> {
    let claims = state
        .authenticator
        .authenticate(&headers, "flash.backups.verify")?;
    if claims.service_instance_id != id {
        return Err(ApiError::Forbidden);
    }
    heterocloud_flash::backups::request_verification(
        state.client.clone(),
        &state.namespace,
        backup_id,
        &claims,
    )
    .await
    .map_err(backup_error)?;
    Ok((
        StatusCode::ACCEPTED,
        Json(json!({"id":backup_id,"verification_requested":true})),
    ))
}

async fn get_backup_source(
    State(state): State<Arc<AppState>>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
) -> Result<Json<Value>, ApiError> {
    let claims = state
        .authenticator
        .authenticate(&headers, "flash.backups.source")?;
    validate_command(&claims, id, claims.generation)?;
    if state.backup_snapshot_class.is_empty() {
        return Err(ApiError::NotReady);
    }
    Ok(Json(
        heterocloud_flash::backups::source(state.client.clone(), &state.namespace, &claims)
            .await
            .map_err(backup_error)?,
    ))
}

async fn create_backup(
    State(state): State<Arc<AppState>>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
    Json(request): Json<heterocloud_flash::backups::BackupRequest>,
) -> Result<impl IntoResponse, ApiError> {
    let claims = state
        .authenticator
        .authenticate(&headers, "flash.backups.create")?;
    validate_command(&claims, id, claims.generation)?;
    let backup = heterocloud_flash::backups::create(
        state.client.clone(),
        &state.namespace,
        &state.backup_snapshot_class,
        &claims,
        request,
    )
    .await
    .map_err(backup_error)?;
    Ok((
        StatusCode::ACCEPTED,
        Json(heterocloud_flash::backups::view(&backup)),
    ))
}

async fn get_backup(
    State(state): State<Arc<AppState>>,
    Path((id, backup_id)): Path<(Uuid, Uuid)>,
    headers: HeaderMap,
) -> Result<Json<Value>, ApiError> {
    let claims = state
        .authenticator
        .authenticate(&headers, "flash.backups.get")?;
    validate_command(&claims, id, claims.generation)?;
    let backup =
        heterocloud_flash::backups::get(state.client.clone(), &state.namespace, backup_id, &claims)
            .await
            .map_err(backup_error)?;
    Ok(Json(heterocloud_flash::backups::view(&backup)))
}

async fn delete_backup(
    State(state): State<Arc<AppState>>,
    Path((id, backup_id)): Path<(Uuid, Uuid)>,
    headers: HeaderMap,
) -> Result<Json<Value>, ApiError> {
    let claims = state
        .authenticator
        .authenticate(&headers, "flash.backups.delete")?;
    validate_command(&claims, id, claims.generation)?;
    let deleted = heterocloud_flash::backups::delete(
        state.client.clone(),
        &state.namespace,
        backup_id,
        &claims,
    )
    .await
    .map_err(backup_error)?;
    Ok(Json(json!({"deleted":deleted})))
}

async fn list_gpu_types(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> Result<impl IntoResponse, ApiError> {
    let claims = state
        .authenticator
        .authenticate(&headers, PROVIDER_GPU_TYPES_LIST_ACTION)?;
    let devices = state.gpu_devices.list(&ListParams::default()).await?;
    let user_id = claims
        .user_id
        .map(|value| value.to_string())
        .unwrap_or_default();
    Ok(Json(json!({
        "items": visible_gpu_catalog(
            &devices.items,
            &user_id,
            chrono::Utc::now().timestamp(),
        ).map_err(|_| ApiError::Internal)?
    })))
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct GpuManagementItem {
    management_id: String,
    gpu_type: String,
    display_name: String,
    visibility: FlashGpuVisibility,
    assigned_user_ids: Vec<Uuid>,
    available: bool,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct GpuAccessUpdateRequest {
    management_id: String,
    gpu_type: String,
    display_name: String,
    visibility: FlashGpuVisibility,
    assigned_user_ids: Vec<Uuid>,
}

fn gpu_access_apply_patch(request: &GpuAccessUpdateRequest) -> Value {
    json!({
        "apiVersion": "flash.heterocloud.io/v1alpha1",
        "kind": "FlashGpuDevice",
        "metadata": {"name": request.management_id},
        "spec": {
            "visibility": request.visibility,
            "private_assignments": request
                .assigned_user_ids
                .iter()
                .map(Uuid::to_string)
                .collect::<Vec<_>>(),
        }
    })
}

fn management_item(device: &FlashGpuDevice, now: i64) -> GpuManagementItem {
    let mut assigned_user_ids = device
        .spec
        .private_assignments
        .iter()
        .filter_map(|value| Uuid::parse_str(value).ok())
        .collect::<Vec<_>>();
    assigned_user_ids.sort_unstable();
    assigned_user_ids.dedup();
    GpuManagementItem {
        management_id: device.metadata.name.clone().unwrap_or_default(),
        gpu_type: device.spec.gpu_type.clone(),
        display_name: device.spec.model.clone(),
        visibility: device.spec.visibility,
        assigned_user_ids,
        available: gpu_device_available(device, now),
    }
}

fn validate_admin_claims(claims: &ProviderClaims) -> Result<(), ApiError> {
    if claims.subject != Uuid::nil()
        || claims.user_id.is_some()
        || claims.organization_id != Uuid::nil()
        || claims.project_id != Uuid::nil()
        || claims.service_instance_id != Uuid::nil()
        || claims.generation != 1
    {
        return Err(ApiError::Forbidden);
    }
    Ok(())
}

#[derive(Clone, Debug, Serialize)]
struct UsageItem {
    organization_id: Uuid,
    project_id: Uuid,
    service_instance_id: Uuid,
    display_name: String,
    active: bool,
    ready_replicas: u32,
    cpu_millis: u32,
    memory_mib: u32,
    gpu_count: u32,
    weekly_usage: FlashWeeklyUsage,
}

fn usage_id(value: &str) -> Result<Uuid, ApiError> {
    Uuid::parse_str(value).map_err(|_| ApiError::Internal)
}

fn merge_usage(current: &mut FlashWeeklyUsage, other: &FlashWeeklyUsage) {
    if current.week_started_at != other.week_started_at {
        return;
    }
    current.cpu_millicore_seconds = current
        .cpu_millicore_seconds
        .max(other.cpu_millicore_seconds);
    current.memory_mib_seconds = current.memory_mib_seconds.max(other.memory_mib_seconds);
    current.gpu_seconds = current.gpu_seconds.max(other.gpu_seconds);
    current.last_metered_at = current.last_metered_at.max(other.last_metered_at);
}

fn usage_items(
    services: Vec<FlashService>,
    records: Vec<FlashUsageRecord>,
    now: i64,
) -> Result<Vec<UsageItem>, ApiError> {
    let week_started_at = utc_week_start(now);
    let mut items = BTreeMap::new();
    for record in records {
        if record.spec.usage.week_started_at != week_started_at {
            continue;
        }
        let service_instance_id = usage_id(&record.spec.service_instance_id)?;
        items.insert(
            service_instance_id,
            UsageItem {
                organization_id: usage_id(&record.spec.organization_id)?,
                project_id: usage_id(&record.spec.project_id)?,
                service_instance_id,
                display_name: record.spec.display_name,
                active: false,
                ready_replicas: 0,
                cpu_millis: record.spec.cpu_millis,
                memory_mib: record.spec.memory_mib,
                gpu_count: record.spec.gpu_count,
                weekly_usage: record.spec.usage,
            },
        );
    }
    for service in services {
        if service.metadata.deletion_timestamp.is_some() {
            continue;
        }
        let service_instance_id = usage_id(&service.spec.service_instance_id)?;
        let mut weekly_usage = projected_weekly_usage(&service, now);
        if let Some(recorded) = items.get(&service_instance_id) {
            if recorded.organization_id != usage_id(&service.spec.organization_id)? {
                return Err(ApiError::Internal);
            }
            merge_usage(&mut weekly_usage, &recorded.weekly_usage);
        }
        // Current policy is authoritative even when the durable counter was
        // written before an owner changed a quota.
        weekly_usage.max_cpu_millicore_seconds =
            service.spec.policy.max_weekly_cpu_millicore_seconds;
        weekly_usage.max_memory_mib_seconds = service.spec.policy.max_weekly_memory_mib_seconds;
        weekly_usage.max_gpu_seconds = service.spec.policy.max_weekly_gpu_seconds;
        items.insert(
            service_instance_id,
            UsageItem {
                organization_id: usage_id(&service.spec.organization_id)?,
                project_id: usage_id(&service.spec.project_id)?,
                service_instance_id,
                display_name: service.spec.display_name,
                active: true,
                ready_replicas: service.status.as_ref().map_or(0, |status| {
                    u32::try_from(status.ready_replicas.max(0)).unwrap_or_default()
                }),
                cpu_millis: service.spec.workload.cpu_millis,
                memory_mib: service.spec.workload.memory_mib,
                gpu_count: service.spec.workload.effective_gpu_count(),
                weekly_usage,
            },
        );
    }
    Ok(items.into_values().collect())
}

async fn list_usage(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> Result<impl IntoResponse, ApiError> {
    let claims = state
        .authenticator
        .authenticate(&headers, PROVIDER_USAGE_LIST_ACTION)?;
    validate_admin_claims(&claims)?;
    let now = chrono::Utc::now().timestamp();
    let service_params = ListParams::default();
    let record_params = ListParams::default();
    let (services, records) = tokio::try_join!(
        state.services.list(&service_params),
        state.usage_records.list(&record_params)
    )?;
    Ok(Json(json!({
        "generated_at": now,
        "week_started_at": utc_week_start(now),
        "items": usage_items(services.items, records.items, now)?,
    })))
}

async fn list_gpu_inventory(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> Result<impl IntoResponse, ApiError> {
    let claims = state
        .authenticator
        .authenticate(&headers, PROVIDER_GPU_CATALOG_LIST_ACTION)?;
    validate_admin_claims(&claims)?;
    let now = chrono::Utc::now().timestamp();
    let devices = state.gpu_devices.list(&ListParams::default()).await?.items;
    validate_gpu_inventory_models(&devices).map_err(|_| ApiError::Internal)?;
    let mut items = devices
        .iter()
        .map(|device| management_item(device, now))
        .collect::<Vec<_>>();
    items.sort_by(|left, right| left.management_id.cmp(&right.management_id));
    Ok(Json(json!({"items": items})))
}

async fn update_gpu_access(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(mut request): Json<GpuAccessUpdateRequest>,
) -> Result<impl IntoResponse, ApiError> {
    let claims = state
        .authenticator
        .authenticate(&headers, PROVIDER_GPU_ACCESS_UPDATE_ACTION)?;
    validate_admin_claims(&claims)?;
    request.assigned_user_ids.sort_unstable();
    request.assigned_user_ids.dedup();
    let current = state
        .gpu_devices
        .get_opt(&request.management_id)
        .await?
        .ok_or(ApiError::NotFound)?;
    if current.spec.gpu_type != request.gpu_type || current.spec.model != request.display_name {
        return Err(ApiError::Conflict(
            "GPU inventory changed; refresh the catalog and retry".into(),
        ));
    }
    let access_patch = gpu_access_apply_patch(&request);
    let updated = state
        .gpu_devices
        .patch(
            &request.management_id,
            &PatchParams::apply(GPU_ACCESS_FIELD_MANAGER).force(),
            &Patch::Apply(access_patch),
        )
        .await?;
    Ok(Json(management_item(
        &updated,
        chrono::Utc::now().timestamp(),
    )))
}

async fn live() -> impl IntoResponse {
    (StatusCode::OK, Json(json!({"status": "ok"})))
}

async fn ready(State(state): State<Arc<AppState>>) -> Result<impl IntoResponse, ApiError> {
    if state.draining.load(Ordering::Acquire) {
        return Err(ApiError::Draining);
    }
    state.services.list(&ListParams::default().limit(1)).await?;
    Ok((StatusCode::OK, Json(json!({"status": "ready"}))))
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ReconcileRequest {
    generation: i64,
    name: String,
    spec: Value,
    #[serde(default)]
    policy: FlashServicePolicy,
    #[serde(default)]
    quota_user_id: Option<Uuid>,
    #[serde(default)]
    quota_only: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PlacementRequest {
    name: String,
    spec: FlashSpec,
    existing: bool,
}

async fn placement_preflight(
    State(state): State<Arc<AppState>>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
    Json(request): Json<PlacementRequest>,
) -> Result<Json<PlacementVerdict>, ApiError> {
    let claims = state
        .authenticator
        .authenticate(&headers, "flash.placement.check")?;
    validate_command(&claims, id, claims.generation)?;
    if id.is_nil()
        || claims.organization_id.is_nil()
        || claims.project_id.is_nil()
        || claims.generation < 1
        || (!request.existing && claims.generation != 1)
    {
        return Err(ApiError::Forbidden);
    }
    validate_display_name(&request.name)?;
    request
        .spec
        .validate()
        .map_err(|error| ApiError::BadRequest(error.to_string()))?;
    let Some(placement) = &state.placement else {
        return Ok(Json(PlacementVerdict::unavailable()));
    };
    let Ok(_slot) = state.placement_slots.try_acquire() else {
        return Ok(Json(PlacementVerdict::unavailable()));
    };
    let result = time::timeout(Duration::from_secs(18), async {
        let name = resource_name(id);
        let existing = state.services.get_opt(&name).await?;
        if let Some(service) = &existing {
            if !request.existing
                || service.spec.organization_id != claims.organization_id.to_string()
                || service.spec.service_instance_id != id.to_string()
            {
                return Err(ApiError::Forbidden);
            }
            if service.spec.desired_generation > claims.generation
                || service.metadata.deletion_timestamp.is_some()
            {
                return Ok(PlacementVerdict::unavailable());
            }
        }
        let flash = FlashService::new(
            &name,
            FlashServiceSpec {
                desired_generation: claims.generation,
                display_name: request.name,
                organization_id: claims.organization_id.to_string(),
                project_id: claims.project_id.to_string(),
                service_instance_id: id.to_string(),
                subject_id: requester_user_id(&claims),
                quota_user_id: None,
                policy: FlashServicePolicy::default(),
                workload: request.spec,
            },
        );
        Ok(placement
            .preview(&state.client, &state.namespace, &flash, existing.as_ref())
            .await
            .unwrap_or_else(|_| PlacementVerdict::unavailable()))
    })
    .await;
    Ok(Json(match result {
        Ok(Ok(verdict)) => verdict,
        Ok(Err(ApiError::Forbidden)) => return Err(ApiError::Forbidden),
        Ok(Err(_)) | Err(_) => PlacementVerdict::unavailable(),
    }))
}

fn quota_only_patch(
    resource_version: &str,
    quota_user_id: Option<&str>,
    policy: &FlashServicePolicy,
) -> Value {
    json!({
        "metadata": { "resourceVersion": resource_version },
        "spec": {
            "quota_user_id": quota_user_id,
            "policy": {
                "max_weekly_cpu_millicore_seconds": policy.max_weekly_cpu_millicore_seconds,
                "max_weekly_memory_mib_seconds": policy.max_weekly_memory_mib_seconds,
                "max_weekly_gpu_seconds": policy.max_weekly_gpu_seconds,
                "member": policy.member,
                "cloud_organization": policy.cloud_organization,
            }
        }
    })
}

fn requester_user_id(claims: &ProviderClaims) -> Option<String> {
    claims.user_id.map(|value| value.to_string())
}

fn validate_cloud_organization_policy(
    policy: &FlashServicePolicy,
    account: Uuid,
) -> Result<(), ApiError> {
    let Some(cloud) = &policy.cloud_organization else {
        return Ok(());
    };
    let mut ids = std::collections::BTreeSet::new();
    if cloud.account_ids.is_empty()
        || cloud.account_ids.len() > 10_000
        || cloud.max_weekly_cpu_millicore_seconds > MAX_WEEKLY_CPU_MILLICORE_SECONDS
        || cloud.max_weekly_memory_mib_seconds > MAX_WEEKLY_MEMORY_MIB_SECONDS
        || cloud.max_weekly_gpu_seconds > MAX_WEEKLY_GPU_SECONDS
    {
        return Err(ApiError::BadRequest(
            "invalid cloud organization weekly quota".into(),
        ));
    }
    for raw in &cloud.account_ids {
        let id = Uuid::parse_str(raw)
            .map_err(|_| ApiError::BadRequest("invalid cloud organization account".into()))?;
        if id.to_string() != *raw || !ids.insert(id) {
            return Err(ApiError::BadRequest(
                "invalid cloud organization account".into(),
            ));
        }
    }
    if !ids.contains(&account) {
        return Err(ApiError::BadRequest(
            "cloud organization quota must include the service account".into(),
        ));
    }
    Ok(())
}

fn preserve_existing_member_quota(
    existing_user: Option<&str>,
    existing_member: Option<&heterocloud_flash::crd::FlashMemberWeeklyLimits>,
    quota_user_id: &mut Option<String>,
    policy: &mut FlashServicePolicy,
) -> Result<(), ApiError> {
    if let Some(existing_user) = existing_user {
        if quota_user_id
            .as_deref()
            .is_some_and(|user| user != existing_user)
        {
            return Err(ApiError::Conflict(
                "the allocation owner cannot change".into(),
            ));
        }
        if quota_user_id.is_none() {
            // Old workers omit these fields during a rolling upgrade. They
            // must not erase an allocation owner or a member's limits.
            *quota_user_id = Some(existing_user.to_owned());
            policy.member = existing_member.cloned();
        }
    }
    Ok(())
}

async fn reconcile(
    State(state): State<Arc<AppState>>,
    Path(service_instance_id): Path<Uuid>,
    headers: HeaderMap,
    Json(request): Json<ReconcileRequest>,
) -> Result<impl IntoResponse, ApiError> {
    if state.draining.load(Ordering::Acquire) {
        return Err(ApiError::Draining);
    }
    let claims = state
        .authenticator
        .authenticate(&headers, PROVIDER_RECONCILE_ACTION)?;
    validate_command(&claims, service_instance_id, request.generation)?;
    validate_display_name(&request.name)?;
    let spec: FlashSpec = serde_json::from_value(request.spec)
        .map_err(|_| ApiError::BadRequest("Flash spec is invalid".into()))?;
    spec.validate()
        .map_err(|error| ApiError::BadRequest(error.to_string()))?;
    let expected_runtime_class = workload_runtime_class(spec.effective_gpu_count());
    let mut subject_id = requester_user_id(&claims);
    validate_cloud_organization_policy(&request.policy, claims.organization_id)?;
    if request.policy.max_weekly_gpu_seconds > MAX_WEEKLY_GPU_SECONDS {
        return Err(ApiError::BadRequest(
            "weekly GPU limit exceeds the provider safety maximum".into(),
        ));
    }
    if request.policy.max_weekly_cpu_millicore_seconds > MAX_WEEKLY_CPU_MILLICORE_SECONDS {
        return Err(ApiError::BadRequest(
            "weekly CPU limit exceeds the provider safety maximum".into(),
        ));
    }
    if request.policy.max_weekly_memory_mib_seconds > MAX_WEEKLY_MEMORY_MIB_SECONDS {
        return Err(ApiError::BadRequest(
            "weekly memory limit exceeds the provider safety maximum".into(),
        ));
    }
    if let Some(member) = &request.policy.member
        && (request.quota_user_id.is_none()
            || member.max_weekly_cpu_millicore_seconds
                > request.policy.max_weekly_cpu_millicore_seconds
            || member.max_weekly_memory_mib_seconds > request.policy.max_weekly_memory_mib_seconds
            || member.max_weekly_gpu_seconds > request.policy.max_weekly_gpu_seconds)
    {
        return Err(ApiError::BadRequest("invalid member weekly quota".into()));
    }
    let resource_name = resource_name(service_instance_id);
    let mut quota_user_id = request.quota_user_id.map(|value| value.to_string());
    let mut policy = request.policy;
    let quota_only = request.quota_only;

    let mut resumed = false;
    if let Some(existing) = state.services.get_opt(&resource_name).await? {
        if existing.spec.workload.restore_from_backup_id != spec.restore_from_backup_id {
            return Err(ApiError::Conflict(
                "the source of a persistent disk is immutable".into(),
            ));
        }
        if existing.spec.organization_id != claims.organization_id.to_string() {
            return Err(ApiError::Forbidden);
        }
        preserve_existing_member_quota(
            existing.spec.quota_user_id.as_deref(),
            existing.spec.policy.member.as_ref(),
            &mut quota_user_id,
            &mut policy,
        )?;
        // An older worker may omit the new policy during a rolling upgrade.
        // It must never erase an already-enforced cloud organization ceiling.
        if policy.cloud_organization.is_none() {
            policy.cloud_organization = existing.spec.policy.cloud_organization.clone();
        }
        if existing.spec.desired_generation > request.generation {
            return Err(ApiError::Conflict("generation is stale".into()));
        }
        if existing.spec.desired_generation == request.generation
            && (existing.spec.display_name != request.name
                || existing.spec.project_id != claims.project_id.to_string()
                || existing.spec.workload != spec)
        {
            return Err(ApiError::Conflict(
                "generation was already used for different desired state".into(),
            ));
        }
        if existing.spec.desired_generation == request.generation {
            // A quota-only reconciliation may be issued by another principal.
            // Preserve the GPU access subject for the existing generation.
            subject_id = existing.spec.subject_id.clone();
        }
        if quota_only {
            if existing.spec.desired_generation != request.generation {
                return Err(ApiError::Conflict(
                    "quota update requires the current generation".into(),
                ));
            }
            // Only update quota fields and use a resource-version precondition.
            // A concurrent service edit must not be reverted by a quota refresh.
            let version = existing
                .metadata
                .resource_version
                .as_deref()
                .ok_or(ApiError::Internal)?;
            let resource = state
                .services
                .patch(
                    &resource_name,
                    &PatchParams::default(),
                    &Patch::Merge(quota_only_patch(version, quota_user_id.as_deref(), &policy)),
                )
                .await?;
            return Ok((
                StatusCode::ACCEPTED,
                Json(AcceptedOperation::for_resource(
                    service_instance_id,
                    request.generation,
                    PROVIDER_RECONCILE_ACTION,
                    serde_json::to_value(resource.status).map_err(|_| ApiError::Internal)?,
                )),
            ));
        }
        resumed = existing.spec.workload.stopped && !spec.stopped;
    } else if quota_only {
        return Err(ApiError::Conflict(
            "quota update requires an existing service".into(),
        ));
    } else if let Some(id) = spec.restore_from_backup_id {
        let backup = Api::<heterocloud_flash::backups::FlashBackup>::namespaced(
            state.client.clone(),
            &state.namespace,
        )
        .get_opt(&heterocloud_flash::backups::backup_name(id))
        .await?
        .ok_or(ApiError::NotFound)?;
        if backup.spec.organization_id != claims.organization_id {
            return Err(ApiError::Forbidden);
        }
        if !spec.stopped
            || backup.metadata.deletion_timestamp.is_some()
            || backup.status.as_ref().is_none_or(|s| s.phase != "ready")
        {
            return Err(ApiError::Conflict(
                "a restored service must be created stopped from a ready backup".into(),
            ));
        }
    }

    let explicitly_stopped = spec.stopped;
    let mut desired = FlashService::new(
        &resource_name,
        FlashServiceSpec {
            desired_generation: request.generation,
            display_name: request.name,
            organization_id: claims.organization_id.to_string(),
            project_id: claims.project_id.to_string(),
            service_instance_id: service_instance_id.to_string(),
            subject_id,
            quota_user_id,
            policy,
            workload: spec,
        },
    );
    if resumed {
        desired.metadata.annotations = Some(BTreeMap::from([(
            heterocloud_flash::reconcile::LAST_ACTIVITY_ANNOTATION.into(),
            chrono::Utc::now().timestamp().to_string(),
        )]));
    }
    let resource = state
        .services
        .patch(
            &resource_name,
            &PatchParams::apply(FIELD_MANAGER).force(),
            &Patch::Apply(&desired),
        )
        .await?;
    let current_status = resource
        .status
        .as_ref()
        .filter(|status| status.observed_generation == request.generation);
    let ready = current_status.is_some_and(|status| {
        status.phase == FlashServicePhase::Ready
            && status.runtime_class == expected_runtime_class
            && status.stopped == explicitly_stopped
    });
    if current_status.is_some_and(|status| status.phase == FlashServicePhase::Error) {
        return Ok((
            StatusCode::ACCEPTED,
            Json(AcceptedOperation::for_resource(
                service_instance_id,
                request.generation,
                PROVIDER_RECONCILE_ACTION,
                serde_json::to_value(resource.status).map_err(|_| ApiError::Internal)?,
            )),
        ));
    }
    if !ready {
        return Err(ApiError::NotReady);
    }
    Ok((
        StatusCode::ACCEPTED,
        Json(AcceptedOperation::for_resource(
            service_instance_id,
            request.generation,
            PROVIDER_RECONCILE_ACTION,
            serde_json::to_value(resource.status).map_err(|_| ApiError::Internal)?,
        )),
    ))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DeleteQuery {
    generation: i64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct LoadBalancerSecretWrite {
    value: String,
}

async fn load_balancer_secret_context(
    state: &AppState,
    headers: &HeaderMap,
    id: Uuid,
    name: &str,
) -> Result<(ProviderClaims, Option<FlashService>), ApiError> {
    let claims = state
        .authenticator
        .authenticate(headers, heterocloud_flash::lb_auth::SECRET_ACTION)?;
    validate_command(&claims, id, claims.generation)?;
    let reference = heterocloud_flash::domain::FlashOidcAuthentication {
        issuer_url: "https://issuer.example".into(),
        client_id: "validation".into(),
        client_secret_ref: name.into(),
        scopes: vec![],
    };
    reference
        .validate()
        .map_err(|_| ApiError::BadRequest("Invalid client secret reference".into()))?;
    let resource = state.services.get_opt(&resource_name(id)).await?;
    if let Some(resource) = &resource {
        validate_resource_identity(resource, &claims, id)?;
        if resource.spec.desired_generation > claims.generation
            || resource.metadata.deletion_timestamp.is_some()
        {
            return Err(ApiError::Conflict(
                "generation is stale or service is deleting".into(),
            ));
        }
    }
    Ok((claims, resource))
}

async fn put_load_balancer_secret(
    State(state): State<Arc<AppState>>,
    Path((id, name)): Path<(Uuid, String)>,
    headers: HeaderMap,
    Json(request): Json<LoadBalancerSecretWrite>,
) -> Result<StatusCode, ApiError> {
    if request.value.is_empty() || request.value.len() > 16_384 || request.value.contains('\0') {
        return Err(ApiError::BadRequest(
            "Client secret must contain 1 to 16384 bytes without NUL".into(),
        ));
    }
    let (claims, resource) = load_balancer_secret_context(&state, &headers, id, &name).await?;
    if resource.as_ref().is_some_and(|resource| {
        resource
            .spec
            .workload
            .exposure
            .authentication
            .as_ref()
            .is_some_and(|auth| auth.client_secret_ref == name)
    }) {
        heterocloud_flash::lb_auth::block_existing_route(
            state.client.clone(),
            &state.namespace,
            &resource_name(id),
        )
        .await
        .map_err(|_| ApiError::Internal)?;
    }
    let secrets = Api::<Secret>::namespaced(state.client.clone(), &state.namespace);
    let secret_name = heterocloud_flash::lb_auth::secret_name(id, &name);
    let labels = json!({"flash.heterocloud.io/credential":"oidc", "flash.heterocloud.io/instance":id.to_string(),
        "flash.heterocloud.io/organization":claims.organization_id.to_string(), "flash.heterocloud.io/project":claims.project_id.to_string()});
    if let Some(existing) = secrets
        .get_opt(&secret_name)
        .await
        .map_err(|_| ApiError::Internal)?
        && serde_json::to_value(existing.metadata.labels).map_err(|_| ApiError::Internal)? != labels
    {
        return Err(ApiError::Forbidden);
    }
    let mut desired = json!({"apiVersion":"v1", "kind":"Secret", "metadata":{"name":secret_name,"labels":labels},
        "type":"Opaque", "data":{"client-secret":k8s_openapi::ByteString(request.value.into_bytes())}});
    if let Some(owner) = resource
        .as_ref()
        .and_then(|resource| resource.controller_owner_ref(&()))
    {
        desired["metadata"]["ownerReferences"] = json!([owner]);
    }
    secrets
        .patch(
            &secret_name,
            &PatchParams::apply("heterocloud-flash-oidc-secret").force(),
            &Patch::Apply(&desired),
        )
        .await
        .map_err(|_| ApiError::Internal)?;
    Ok(StatusCode::NO_CONTENT)
}

async fn delete_load_balancer_secret(
    State(state): State<Arc<AppState>>,
    Path((id, name)): Path<(Uuid, String)>,
    headers: HeaderMap,
) -> Result<StatusCode, ApiError> {
    let (_, resource) = load_balancer_secret_context(&state, &headers, id, &name).await?;
    if resource.as_ref().is_some_and(|resource| {
        resource
            .spec
            .workload
            .exposure
            .authentication
            .as_ref()
            .is_some_and(|auth| auth.client_secret_ref == name)
    }) {
        return Err(ApiError::Conflict(
            "Detach load balancer authentication before deleting its secret".into(),
        ));
    }
    match Api::<Secret>::namespaced(state.client.clone(), &state.namespace)
        .delete(
            &heterocloud_flash::lb_auth::secret_name(id, &name),
            &DeleteParams::default(),
        )
        .await
    {
        Ok(_) => {}
        Err(kube::Error::Api(error)) if error.code == 404 => {}
        Err(_) => return Err(ApiError::Internal),
    }
    Ok(StatusCode::NO_CONTENT)
}

async fn remove(
    State(state): State<Arc<AppState>>,
    Path(service_instance_id): Path<Uuid>,
    Query(query): Query<DeleteQuery>,
    headers: HeaderMap,
) -> Result<impl IntoResponse, ApiError> {
    let claims = state
        .authenticator
        .authenticate(&headers, PROVIDER_DELETE_ACTION)?;
    validate_command(&claims, service_instance_id, query.generation)?;
    let resource_name = resource_name(service_instance_id);
    let Some(existing) = state.services.get_opt(&resource_name).await? else {
        return Ok((
            StatusCode::ACCEPTED,
            Json(AcceptedOperation::for_resource(
                service_instance_id,
                query.generation,
                PROVIDER_DELETE_ACTION,
                json!({
                    "phase": "deleted",
                    "observed_generation": query.generation,
                    "runtime_class": RUNTIME_CLASS_NAME,
                }),
            )),
        ));
    };
    if existing.spec.desired_generation > query.generation {
        return Err(ApiError::Conflict("generation is stale".into()));
    }
    state
        .services
        .delete(&resource_name, &DeleteParams::default())
        .await?;
    Err(ApiError::NotReady)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct GenerationQuery {
    generation: i64,
}

async fn get_status(
    State(state): State<Arc<AppState>>,
    Path(service_instance_id): Path<Uuid>,
    Query(query): Query<GenerationQuery>,
    headers: HeaderMap,
) -> Result<Json<FlashServiceStatus>, ApiError> {
    let claims = state
        .authenticator
        .authenticate(&headers, PROVIDER_STATUS_GET_ACTION)?;
    validate_command(&claims, service_instance_id, query.generation)?;
    let resource = state
        .services
        .get_opt(&resource_name(service_instance_id))
        .await?
        .ok_or(ApiError::NotFound)?;
    Ok(Json(
        status_for_access(&resource, &claims, service_instance_id, query.generation)?.clone(),
    ))
}

fn status_for_access<'a>(
    resource: &'a FlashService,
    claims: &ProviderClaims,
    service_instance_id: Uuid,
    generation: i64,
) -> Result<&'a FlashServiceStatus, ApiError> {
    validate_resource_identity(resource, claims, service_instance_id)?;
    if resource.spec.desired_generation != generation {
        return Err(ApiError::Conflict(
            "generation does not match current desired state".into(),
        ));
    }
    resource
        .status
        .as_ref()
        .filter(|status| status.observed_generation == generation)
        .ok_or(ApiError::NotReady)
}

#[derive(Clone, Debug, Serialize)]
struct ContainerSummary {
    name: String,
    phase: String,
    ready: bool,
}

async fn list_containers(
    State(state): State<Arc<AppState>>,
    Path(service_instance_id): Path<Uuid>,
    Query(query): Query<GenerationQuery>,
    headers: HeaderMap,
) -> Result<impl IntoResponse, ApiError> {
    let claims = state
        .authenticator
        .authenticate(&headers, PROVIDER_LIST_CONTAINERS_ACTION)?;
    validate_command(&claims, service_instance_id, query.generation)?;
    validate_resource_scope(&state, &claims, service_instance_id, query.generation).await?;
    let mut containers = state
        .pods
        .list(&service_pod_selector(service_instance_id))
        .await?
        .items
        .into_iter()
        .filter_map(container_summary)
        .collect::<Vec<_>>();
    containers.sort_by(|left, right| left.name.cmp(&right.name));
    Ok(Json(json!({ "items": containers })))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct LogsQuery {
    generation: i64,
    pod: Option<String>,
    #[serde(default)]
    previous: bool,
    tail_lines: Option<u16>,
    since_time: Option<String>,
}

async fn get_logs(
    State(state): State<Arc<AppState>>,
    Path(service_instance_id): Path<Uuid>,
    Query(query): Query<LogsQuery>,
    headers: HeaderMap,
) -> Result<impl IntoResponse, ApiError> {
    let claims = state
        .authenticator
        .authenticate(&headers, PROVIDER_GET_LOGS_ACTION)?;
    validate_command(&claims, service_instance_id, query.generation)?;
    if query.pod.is_none()
        && (query.previous || query.tail_lines.is_some() || query.since_time.is_some())
    {
        return Err(ApiError::BadRequest("log options require a pod".into()));
    }
    let tail_lines = query.tail_lines.map(i64::from).unwrap_or(MAX_LOG_LINES);
    if !(1..=MAX_LOG_LINES).contains(&tail_lines) {
        return Err(ApiError::BadRequest(format!(
            "tail_lines must be between 1 and {MAX_LOG_LINES}"
        )));
    }
    let since_time = query
        .since_time
        .as_deref()
        .map(str::parse)
        .transpose()
        .map_err(|_| ApiError::BadRequest("since_time must be an RFC 3339 timestamp".into()))?;
    validate_resource_scope(&state, &claims, service_instance_id, query.generation).await?;
    let mut containers = state
        .pods
        .list(&service_pod_selector(service_instance_id))
        .await?
        .items
        .into_iter()
        .filter(|pod| pod_belongs_to_service(pod, service_instance_id))
        .filter_map(container_summary)
        .collect::<Vec<_>>();
    containers.sort_by(|left, right| left.name.cmp(&right.name));
    let (text, truncated) = if let Some(ref name) = query.pod {
        if !containers.iter().any(|container| container.name == *name) {
            // A vanished or unrelated pod is indistinguishable to the caller.
            // Keep the provider healthy signal separate from a stale selection.
            return Err(ApiError::NotFound);
        }
        let params = LogParams {
            container: Some("workload".into()),
            limit_bytes: Some(MAX_LOG_BYTES as i64),
            tail_lines: Some(tail_lines),
            since_time,
            previous: query.previous,
            timestamps: true,
            ..LogParams::default()
        };
        let bytes = time::timeout(LOG_TIMEOUT, async {
            let stream = state.pods.log_stream(name, &params).await?;
            let mut bounded = stream.take((MAX_LOG_BYTES + 1) as u64);
            let mut bytes = Vec::new();
            bounded
                .read_to_end(&mut bytes)
                .await
                .map_err(|_| ApiError::Internal)?;
            Ok::<_, ApiError>(bytes)
        })
        .await
        .map_err(|_| ApiError::NotReady)??;
        let truncated = bytes.len() >= MAX_LOG_BYTES;
        let text = String::from_utf8_lossy(&bytes[..bytes.len().min(MAX_LOG_BYTES)]).into_owned();
        (Some(text), truncated)
    } else {
        (None, false)
    };
    let mut response = Json(json!({ "items": containers, "pod": query.pod,
        "previous": query.previous, "text": text, "truncated": truncated }))
    .into_response();
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        http::HeaderValue::from_static("no-store"),
    );
    Ok(response)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ExecQuery {
    generation: i64,
    pod: String,
}

async fn exec(
    State(state): State<Arc<AppState>>,
    Path(service_instance_id): Path<Uuid>,
    Query(query): Query<ExecQuery>,
    headers: HeaderMap,
    upgrade: WebSocketUpgrade,
) -> Result<impl IntoResponse, ApiError> {
    if state.draining.load(Ordering::Acquire) {
        return Err(ApiError::Draining);
    }
    let claims = state
        .authenticator
        .authenticate(&headers, PROVIDER_EXEC_ACTION)?;
    validate_command(&claims, service_instance_id, query.generation)?;
    validate_resource_scope(&state, &claims, service_instance_id, query.generation).await?;
    let pod = state.pods.get(&query.pod).await?;
    if !pod_belongs_to_service(&pod, service_instance_id) || !pod_can_exec(&pod) {
        return Err(ApiError::Forbidden);
    }
    let permit = Arc::clone(&state.exec_sessions)
        .try_acquire_owned()
        .map_err(|_| ApiError::TooManyExecSessions)?;
    if state.draining.load(Ordering::Acquire) {
        return Err(ApiError::Draining);
    }
    let pods = state.pods.clone();
    let pod_name = query.pod;
    Ok(upgrade
        .max_message_size(MAX_EXEC_MESSAGE_BYTES)
        .on_upgrade(move |socket| exec_shell(socket, pods, pod_name, permit)))
}

// This endpoint is internal and requires the same signed, service-scoped
// provider claim as Web Shell. The command travels inside the WebSocket,
// rather than in a URL that could be retained by ingress logs.
async fn ssh_exec(
    State(state): State<Arc<AppState>>,
    Path(service_instance_id): Path<Uuid>,
    Query(query): Query<ExecQuery>,
    headers: HeaderMap,
    upgrade: WebSocketUpgrade,
) -> Result<impl IntoResponse, ApiError> {
    if state.draining.load(Ordering::Acquire) {
        return Err(ApiError::Draining);
    }
    let claims = state
        .authenticator
        .authenticate(&headers, PROVIDER_EXEC_ACTION)?;
    validate_command(&claims, service_instance_id, query.generation)?;
    validate_resource_scope(&state, &claims, service_instance_id, query.generation).await?;
    let pod = state.pods.get(&query.pod).await?;
    if !pod_belongs_to_service(&pod, service_instance_id) || !pod_can_exec(&pod) {
        return Err(ApiError::Forbidden);
    }
    let permit = Arc::clone(&state.exec_sessions)
        .try_acquire_owned()
        .map_err(|_| ApiError::TooManyExecSessions)?;
    if state.draining.load(Ordering::Acquire) {
        return Err(ApiError::Draining);
    }
    Ok(upgrade
        .max_message_size(MAX_EXEC_MESSAGE_BYTES)
        .on_upgrade(move |socket| ssh_exec_process(socket, state.pods.clone(), query.pod, permit)))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SshForwardQuery {
    generation: i64,
    pod: String,
    port: u16,
}

async fn ssh_forward(
    State(state): State<Arc<AppState>>,
    Path(service_instance_id): Path<Uuid>,
    Query(query): Query<SshForwardQuery>,
    headers: HeaderMap,
    upgrade: WebSocketUpgrade,
) -> Result<impl IntoResponse, ApiError> {
    if state.draining.load(Ordering::Acquire) {
        return Err(ApiError::Draining);
    }
    if query.port == 0 {
        return Err(ApiError::BadRequest("Invalid port".into()));
    }
    let claims = state
        .authenticator
        .authenticate(&headers, PROVIDER_EXEC_ACTION)?;
    validate_command(&claims, service_instance_id, query.generation)?;
    validate_resource_scope(&state, &claims, service_instance_id, query.generation).await?;
    let pod = state.pods.get(&query.pod).await?;
    if !pod_belongs_to_service(&pod, service_instance_id) || !pod_can_exec(&pod) {
        return Err(ApiError::Forbidden);
    }
    let permit = Arc::clone(&state.exec_sessions)
        .try_acquire_owned()
        .map_err(|_| ApiError::TooManyExecSessions)?;
    if state.draining.load(Ordering::Acquire) {
        return Err(ApiError::Draining);
    }
    Ok(upgrade
        .max_message_size(MAX_EXEC_MESSAGE_BYTES)
        .on_upgrade(move |socket| {
            ssh_forward_stream(socket, state.pods.clone(), query.pod, query.port, permit)
        }))
}

async fn ssh_forward_stream(
    mut socket: WebSocket,
    pods: Api<Pod>,
    pod: String,
    port: u16,
    _permit: OwnedSemaphorePermit,
) {
    let params = AttachParams::default()
        .container("workload")
        .stdin(true)
        .stdout(true)
        .stderr(false)
        .max_stdin_buf_size(MAX_EXEC_MESSAGE_BYTES)
        .max_stdout_buf_size(MAX_EXEC_MESSAGE_BYTES);
    let mut process = match pods
        .exec(
            &pod,
            [
                "/bin/sh",
                "-c",
                SSH_FORWARD_SCRIPT,
                "flash-ssh-forward",
                &port.to_string(),
            ],
            &params,
        )
        .await
    {
        Ok(process) => process,
        Err(error) => {
            tracing::warn!(%pod, port, error = %error, "Flash SSH forwarding failed");
            return;
        }
    };
    let (Some(mut stdin), Some(mut stdout)) = (process.stdin(), process.stdout()) else {
        process.abort();
        return;
    };
    if socket
        .send(Message::Text(json!({"type":"started"}).to_string().into()))
        .await
        .is_err()
    {
        process.abort();
        return;
    }
    let (mut sender, mut receiver) = socket.split();
    let session = async {
        let mut output = vec![0_u8; 8 * 1024];
        loop {
            tokio::select! {
                read = stdout.read(&mut output) => {
                    let count = read.unwrap_or(0);
                    if count == 0 || sender.send(Message::Binary(output[..count].to_vec().into())).await.is_err() { break; }
                }
                message = receiver.next() => match message {
                    Some(Ok(Message::Binary(input))) => { if stdin.write_all(&input).await.is_err() { break; } }
                    Some(Ok(Message::Text(control))) if control.as_str() == "eof" => { let _result = stdin.shutdown().await; }
                    Some(Ok(Message::Ping(payload))) => { if sender.send(Message::Pong(payload)).await.is_err() { break; } }
                    Some(Ok(Message::Pong(_))) => {},
                    _ => break,
                },
            }
        }
    };
    let _result = time::timeout(Duration::from_secs(MAX_SSH_SESSION_SECONDS), session).await;
    let _result = sender.send(Message::Close(None)).await;
    process.abort();
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
enum SshExecMessage {
    Start {
        command: Option<String>,
        tty: bool,
        cols: u16,
        rows: u16,
    },
    Resize {
        cols: u16,
        rows: u16,
    },
    Eof,
}

fn ssh_command(command: Option<&str>) -> Option<Vec<String>> {
    match command {
        None => Some(vec![
            "/bin/sh".into(),
            "-c".into(),
            EXEC_SHELL_SCRIPT.into(),
        ]),
        Some(value)
            if !value.is_empty()
                && value.len() <= MAX_SSH_COMMAND_BYTES
                && !value.as_bytes().contains(&0) =>
        {
            Some(vec!["/bin/sh".into(), "-c".into(), value.into()])
        }
        Some(_) => None,
    }
}

fn ssh_exit_code(status: Option<k8s_openapi::apimachinery::pkg::apis::meta::v1::Status>) -> u32 {
    let Some(status) = status else { return 255 };
    if status.status.as_deref() == Some("Success") {
        return 0;
    }
    status
        .details
        .into_iter()
        .flat_map(|details| details.causes.unwrap_or_default())
        .find(|cause| cause.reason.as_deref() == Some("ExitCode"))
        .and_then(|cause| cause.message.and_then(|message| message.parse::<u8>().ok()))
        .map_or(255, u32::from)
}

async fn ssh_exec_process(
    mut socket: WebSocket,
    pods: Api<Pod>,
    pod_name: String,
    _permit: OwnedSemaphorePermit,
) {
    let first = time::timeout(Duration::from_secs(15), socket.recv()).await;
    let Ok(Some(Ok(Message::Text(first)))) = first else {
        return;
    };
    let Ok(SshExecMessage::Start {
        command,
        tty,
        cols,
        rows,
    }) = serde_json::from_str::<SshExecMessage>(&first)
    else {
        return;
    };
    let Some(command) = ssh_command(command.as_deref()) else {
        return;
    };
    if tty && (cols == 0 || rows == 0) {
        return;
    }
    let params = AttachParams::default()
        .container("workload")
        .stdin(true)
        .stdout(true)
        .stderr(!tty)
        .tty(tty)
        .max_stdin_buf_size(MAX_EXEC_MESSAGE_BYTES)
        .max_stdout_buf_size(MAX_EXEC_MESSAGE_BYTES)
        .max_stderr_buf_size(MAX_EXEC_MESSAGE_BYTES);
    let mut process = match pods.exec(&pod_name, command, &params).await {
        Ok(process) => process,
        Err(error) => {
            tracing::warn!(%pod_name, error = %error, "Flash SSH command could not be started");
            let _result = socket
                .send(Message::Text(json!({"type":"error"}).to_string().into()))
                .await;
            return;
        }
    };
    let (Some(mut stdin), Some(mut stdout), Some(status)) =
        (process.stdin(), process.stdout(), process.take_status())
    else {
        process.abort();
        return;
    };
    let mut stderr = process.stderr();
    let mut terminal_size = process.terminal_size();
    if let Some(size) = terminal_size.as_mut() {
        let _result = size
            .send(TerminalSize {
                width: cols,
                height: rows,
            })
            .await;
    }
    if socket
        .send(Message::Text(json!({"type":"started"}).to_string().into()))
        .await
        .is_err()
    {
        process.abort();
        return;
    }
    let (mut sender, mut receiver) = socket.split();
    let mut stdout_open = true;
    let mut stderr_open = stderr.is_some();
    let mut stdin_open = true;
    let session = async {
        let mut out = vec![0_u8; 8 * 1024];
        let mut err = vec![0_u8; 8 * 1024];
        while stdout_open || stderr_open {
            tokio::select! {
                read = stdout.read(&mut out), if stdout_open => {
                    match read {
                        Ok(0) | Err(_) => stdout_open = false,
                        Ok(count) => {
                            let mut frame = Vec::with_capacity(count + 1);
                            frame.push(1);
                            frame.extend_from_slice(&out[..count]);
                            if sender.send(Message::Binary(frame.into())).await.is_err() { return false; }
                        }
                    }
                }
                read = async { match stderr.as_mut() { Some(stream) => stream.read(&mut err).await, None => Ok(0) } }, if stderr_open => {
                    match read {
                        Ok(0) | Err(_) => stderr_open = false,
                        Ok(count) => {
                            let mut frame = Vec::with_capacity(count + 1);
                            frame.push(2);
                            frame.extend_from_slice(&err[..count]);
                            if sender.send(Message::Binary(frame.into())).await.is_err() { return false; }
                        }
                    }
                }
                message = receiver.next() => match message {
                    Some(Ok(Message::Binary(input))) if stdin_open => {
                        if stdin.write_all(&input).await.is_err() { stdin_open = false; }
                    }
                    Some(Ok(Message::Text(control))) => match serde_json::from_str::<SshExecMessage>(&control) {
                        Ok(SshExecMessage::Resize { cols, rows }) if cols > 0 && rows > 0 => {
                            if let Some(size) = terminal_size.as_mut() {
                                let _result = size.send(TerminalSize { width: cols, height: rows }).await;
                            }
                        }
                        Ok(SshExecMessage::Eof) => { let _result = stdin.shutdown().await; stdin_open = false; }
                        _ => return false,
                    },
                    Some(Ok(Message::Ping(payload))) => {
                        if sender.send(Message::Pong(payload)).await.is_err() { return false; }
                    }
                    Some(Ok(Message::Pong(_))) | Some(Ok(Message::Binary(_))) => {},
                    _ => return false,
                },
            }
        }
        true
    };
    if matches!(
        time::timeout(Duration::from_secs(MAX_SSH_SESSION_SECONDS), session).await,
        Ok(true)
    ) {
        let status = time::timeout(Duration::from_secs(EXEC_SHUTDOWN_GRACE_SECONDS), status)
            .await
            .ok()
            .flatten();
        let _result = sender
            .send(Message::Text(
                json!({"type":"exit","code":ssh_exit_code(status)})
                    .to_string()
                    .into(),
            ))
            .await;
        let _result = sender.send(Message::Close(None)).await;
    }
    process.abort();
}

async fn validate_resource_scope(
    state: &AppState,
    claims: &ProviderClaims,
    service_instance_id: Uuid,
    generation: i64,
) -> Result<(), ApiError> {
    let resource = state
        .services
        .get(&resource_name(service_instance_id))
        .await?;
    validate_resource_access(&resource, claims, service_instance_id, generation)
}

fn validate_resource_access(
    resource: &FlashService,
    claims: &ProviderClaims,
    service_instance_id: Uuid,
    generation: i64,
) -> Result<(), ApiError> {
    validate_resource_identity(resource, claims, service_instance_id)?;
    if resource.spec.desired_generation != generation {
        return Err(ApiError::Forbidden);
    }
    // Reconciliation may fail before status observes the current command. Diagnostics
    // still operate on the owned, running pods; status freshness is not authorization.
    Ok(())
}

fn validate_resource_identity(
    resource: &FlashService,
    claims: &ProviderClaims,
    service_instance_id: Uuid,
) -> Result<(), ApiError> {
    if resource.spec.service_instance_id != service_instance_id.to_string()
        || resource.spec.organization_id != claims.organization_id.to_string()
        || resource.spec.project_id != claims.project_id.to_string()
        || resource.metadata.deletion_timestamp.is_some()
    {
        return Err(ApiError::Forbidden);
    }
    Ok(())
}

fn service_pod_selector(service_instance_id: Uuid) -> ListParams {
    ListParams::default().labels(&format!(
        "flash.heterocloud.io/instance={service_instance_id}"
    ))
}

fn pod_belongs_to_service(pod: &Pod, service_instance_id: Uuid) -> bool {
    pod.metadata
        .labels
        .as_ref()
        .and_then(|labels| labels.get("flash.heterocloud.io/instance"))
        .is_some_and(|value| value == &service_instance_id.to_string())
}

fn pod_can_exec(pod: &Pod) -> bool {
    pod.metadata.deletion_timestamp.is_none()
        && pod
            .status
            .as_ref()
            .and_then(|status| status.phase.as_deref())
            == Some("Running")
        && pod
            .status
            .as_ref()
            .and_then(|status| status.container_statuses.as_ref())
            .is_some_and(|statuses| {
                statuses.iter().any(|container| {
                    container.name == "workload"
                        && container
                            .state
                            .as_ref()
                            .is_some_and(|state| state.running.is_some())
                })
            })
}

fn container_summary(pod: Pod) -> Option<ContainerSummary> {
    let ready = pod_can_exec(&pod);
    let name = pod.metadata.name?;
    let status = pod.status?;
    let phase = status.phase.unwrap_or_else(|| "Unknown".into());
    Some(ContainerSummary { name, phase, ready })
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
enum TerminalControl {
    Resize { cols: u16, rows: u16 },
}

async fn exec_shell(
    mut socket: WebSocket,
    pods: Api<Pod>,
    pod_name: String,
    _permit: OwnedSemaphorePermit,
) {
    let params = AttachParams::interactive_tty()
        .container("workload")
        .max_stdin_buf_size(MAX_EXEC_MESSAGE_BYTES)
        .max_stdout_buf_size(MAX_EXEC_MESSAGE_BYTES);
    let mut process = match pods
        .exec(&pod_name, ["/bin/sh", "-c", EXEC_SHELL_SCRIPT], &params)
        .await
    {
        Ok(process) => process,
        Err(error) => {
            tracing::warn!(%pod_name, error = %error, "Flash container shell could not be started");
            let _result = socket
                .send(Message::Text(
                    json!({"type": "error", "message": "container shell could not be started"})
                        .to_string()
                        .into(),
                ))
                .await;
            let _result = socket.close().await;
            return;
        }
    };
    let Some(mut stdin) = process.stdin() else {
        process.abort();
        let _result = socket.close().await;
        return;
    };
    let Some(mut stdout) = process.stdout() else {
        process.abort();
        let _result = socket.close().await;
        return;
    };
    let Some(mut terminal_size) = process.terminal_size() else {
        process.abort();
        let _result = socket.close().await;
        return;
    };
    let (mut sender, mut receiver) = socket.split();
    let session = async {
        let mut output = vec![0_u8; 8 * 1024];
        loop {
            tokio::select! {
                read = stdout.read(&mut output) => {
                    let count = read.unwrap_or(0);
                    if count == 0
                        || sender.send(Message::Binary(output[..count].to_vec().into())).await.is_err()
                    {
                        break;
                    }
                }
                message = receiver.next() => {
                    match message {
                        Some(Ok(Message::Binary(input))) => {
                            if stdin.write_all(&input).await.is_err() {
                                break;
                            }
                        }
                        Some(Ok(Message::Text(control))) => {
                            if let Ok(TerminalControl::Resize { cols, rows }) =
                                serde_json::from_str::<TerminalControl>(&control)
                                && cols > 0
                                && rows > 0
                            {
                                let _result = terminal_size
                                    .send(TerminalSize { width: cols, height: rows })
                                    .await;
                            }
                        }
                        Some(Ok(Message::Ping(payload))) => {
                            if sender.send(Message::Pong(payload)).await.is_err() {
                                break;
                            }
                        }
                        Some(Ok(Message::Close(_))) | None | Some(Err(_)) => break,
                        Some(Ok(Message::Pong(_))) => {}
                    }
                }
            }
        }
    };
    let _result = time::timeout(Duration::from_secs(MAX_EXEC_SESSION_SECONDS), session).await;
    let status = process.take_status();
    let _result = stdin.shutdown().await;
    drop(stdin);
    if let Some(status) = status {
        let _result = time::timeout(Duration::from_secs(EXEC_SHUTDOWN_GRACE_SECONDS), status).await;
    }
    process.abort();
}

fn validate_command(
    claims: &ProviderClaims,
    service_instance_id: Uuid,
    generation: i64,
) -> Result<(), ApiError> {
    if claims.service_instance_id != service_instance_id || claims.generation != generation {
        return Err(ApiError::Forbidden);
    }
    Ok(())
}

fn validate_display_name(value: &str) -> Result<(), ApiError> {
    if value.trim() != value || value.is_empty() || value.len() > 120 {
        return Err(ApiError::BadRequest(
            "name must contain between 1 and 120 trimmed characters".into(),
        ));
    }
    Ok(())
}

fn resource_name(service_instance_id: Uuid) -> String {
    format!("flash-{service_instance_id}")
}

#[derive(Serialize)]
struct AcceptedOperation {
    operation_id: Uuid,
    status: Value,
}

impl AcceptedOperation {
    fn for_resource(
        service_instance_id: Uuid,
        generation: i64,
        action: &str,
        status: Value,
    ) -> Self {
        let operation_key = format!("{service_instance_id}:{generation}:{action}");
        Self {
            operation_id: Uuid::new_v5(&Uuid::NAMESPACE_URL, operation_key.as_bytes()),
            status,
        }
    }
}

#[derive(Debug, thiserror::Error)]
enum ApiError {
    #[error("server is draining existing sessions")]
    Draining,
    #[error("service instance was not found")]
    NotFound,
    #[error("{0}")]
    BadRequest(String),
    #[error("provider is still reconciling the resource")]
    NotReady,
    #[error("{0}")]
    Conflict(String),
    #[error("provider command is forbidden")]
    Forbidden,
    #[error("too many active exec sessions")]
    TooManyExecSessions,
    #[error("internal provider error")]
    Internal,
    #[error(transparent)]
    Auth(#[from] AuthError),
    #[error(transparent)]
    Kubernetes(#[from] kube::Error),
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let (status, code) = match &self {
            Self::Draining => (StatusCode::SERVICE_UNAVAILABLE, "server_draining"),
            Self::NotFound => (StatusCode::NOT_FOUND, "not_found"),
            Self::BadRequest(_) => (StatusCode::BAD_REQUEST, "invalid_request"),
            Self::NotReady => (StatusCode::SERVICE_UNAVAILABLE, "operation_in_progress"),
            Self::Conflict(_) => (StatusCode::CONFLICT, "generation_conflict"),
            Self::Forbidden => (StatusCode::FORBIDDEN, "forbidden"),
            Self::TooManyExecSessions => (StatusCode::TOO_MANY_REQUESTS, "exec_limit_reached"),
            Self::Auth(AuthError::MissingCredentials) => {
                (StatusCode::UNAUTHORIZED, "missing_credentials")
            }
            Self::Auth(_) => (StatusCode::UNAUTHORIZED, "invalid_credentials"),
            Self::Internal | Self::Kubernetes(_) => {
                (StatusCode::INTERNAL_SERVER_ERROR, "internal_error")
            }
        };
        let mut response = (
            status,
            Json(json!({"error": {"code": code, "message": self.to_string()}})),
        )
            .into_response();
        if status == StatusCode::SERVICE_UNAVAILABLE {
            response
                .headers_mut()
                .insert(header::RETRY_AFTER, http::HeaderValue::from_static("2"));
        }
        response
    }
}

fn required(name: &'static str) -> Result<String> {
    env::var(name).with_context(|| format!("{name} is required"))
}

fn install_crypto_provider() {
    if rustls::crypto::CryptoProvider::get_default().is_none() {
        let _result = rustls::crypto::ring::default_provider().install_default();
    }
}

async fn shutdown_signal(state: Arc<AppState>) {
    let ctrl_c = async {
        let _result = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut signal) => {
                signal.recv().await;
            }
            Err(_) => std::future::pending::<()>().await,
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    tokio::select! {
        () = ctrl_c => {},
        () = terminate => {},
    }
    state.draining.store(true, Ordering::Release);
}

#[cfg(test)]
mod tests {
    #[test]
    fn ssh_command_rejects_empty_nul_and_oversized_input() {
        assert!(super::ssh_command(None).is_some());
        assert_eq!(
            super::ssh_command(Some("printf test")).map(|v| v[2].clone()),
            Some("printf test".into())
        );
        assert!(super::ssh_command(Some("")).is_none());
        assert!(super::ssh_command(Some("test\0command")).is_none());
        assert!(super::ssh_command(Some(&"x".repeat(super::MAX_SSH_COMMAND_BYTES + 1))).is_none());
    }

    #[test]
    fn ssh_exit_status_preserves_remote_exit_code_and_fails_closed()
    -> Result<(), Box<dyn std::error::Error>> {
        let ok: k8s_openapi::apimachinery::pkg::apis::meta::v1::Status =
            serde_json::from_value(serde_json::json!({"status":"Success"}))?;
        let failed: k8s_openapi::apimachinery::pkg::apis::meta::v1::Status =
            serde_json::from_value(
                serde_json::json!({"status":"Failure","details":{"causes":[{"reason":"ExitCode","message":"42"}]}}),
            )?;
        assert_eq!(super::ssh_exit_code(Some(ok)), 0);
        assert_eq!(super::ssh_exit_code(Some(failed)), 42);
        assert_eq!(super::ssh_exit_code(None), 255);
        Ok(())
    }

    #[test]
    fn ssh_exec_control_rejects_unrecognized_fields() {
        assert!(
            serde_json::from_value::<super::SshExecMessage>(serde_json::json!({
                "type":"start","command":"true","tty":false,"cols":0,"rows":0,"extra":true
            }))
            .is_err()
        );
    }
    use k8s_openapi::api::core::v1::Pod;
    use serde_json::{Value, json};
    use uuid::Uuid;

    use super::{
        ApiError, EXEC_SHELL_SCRIPT, FlashService, ProviderClaims, TerminalControl,
        container_summary, pod_belongs_to_service, pod_can_exec, requester_user_id,
        validate_admin_claims, validate_command, validate_resource_access,
    };

    #[test]
    fn legacy_reconcile_cannot_erase_or_change_member_quota() {
        use heterocloud_flash::crd::{FlashMemberWeeklyLimits, FlashServicePolicy};
        let member = FlashMemberWeeklyLimits {
            max_weekly_cpu_millicore_seconds: 10,
            max_weekly_memory_mib_seconds: 20,
            max_weekly_gpu_seconds: 30,
        };
        let mut owner = None;
        let mut policy = FlashServicePolicy::default();
        assert!(
            super::preserve_existing_member_quota(
                Some("owner"),
                Some(&member),
                &mut owner,
                &mut policy
            )
            .is_ok()
        );
        assert_eq!(owner.as_deref(), Some("owner"));
        assert_eq!(policy.member, Some(member.clone()));
        let mut attempted_change = Some("different-owner".to_owned());
        assert!(matches!(
            super::preserve_existing_member_quota(
                Some("owner"),
                Some(&member),
                &mut attempted_change,
                &mut policy
            ),
            Err(ApiError::Conflict(_))
        ));
    }

    #[test]
    fn cloud_weekly_policy_requires_unique_canonical_account_ids_and_current_account() {
        use heterocloud_flash::crd::{FlashCloudOrganizationWeeklyLimits, FlashServicePolicy};
        let account = Uuid::from_u128(1);
        let mut policy = FlashServicePolicy {
            cloud_organization: Some(FlashCloudOrganizationWeeklyLimits {
                account_ids: vec![account.to_string(), Uuid::from_u128(2).to_string()],
                max_weekly_cpu_millicore_seconds: 100,
                max_weekly_memory_mib_seconds: 100,
                max_weekly_gpu_seconds: 100,
            }),
            ..FlashServicePolicy::default()
        };
        assert!(super::validate_cloud_organization_policy(&policy, account).is_ok());
        assert!(super::validate_cloud_organization_policy(&policy, Uuid::from_u128(3)).is_err());
        if let Some(cloud) = &mut policy.cloud_organization {
            cloud.account_ids.push(account.to_string());
        }
        assert!(super::validate_cloud_organization_policy(&policy, account).is_err());
    }

    #[tokio::test]
    async fn quota_update_succeeds_for_unready_service_without_changing_its_workload()
    -> Result<(), Box<dyn std::error::Error>> {
        use kube::{Api, Client, client::Body};
        use std::sync::{Arc, Mutex};
        use tower::ServiceExt;

        let (mut claims, mut resource) = access_fixture()?;
        claims.action = super::PROVIDER_RECONCILE_ACTION.into();
        claims.issued_at = chrono::Utc::now().timestamp();
        claims.not_before = claims.issued_at - 5;
        claims.expires_at = claims.issued_at + 60;
        resource.metadata.resource_version = Some("42".into());
        let private_key = b"-----BEGIN PRIVATE KEY-----\nMC4CAQAwBQYDK2VwBCIEICKoEEWPLg2OazcyTWzBEw/mMPPXatNOUcEUWDHo2y0Y\n-----END PRIVATE KEY-----\n";
        let public_key = "-----BEGIN PUBLIC KEY-----\nMCowBQYDK2VwAyEAcBpAFx4KtN1FYwvSN0XJMWSGiAJPjzetPXEiuMX2azg=\n-----END PUBLIC KEY-----\n";
        let mut header = jsonwebtoken::Header::new(jsonwebtoken::Algorithm::EdDSA);
        header.kid = Some("quota-test".into());
        let token = jsonwebtoken::encode(
            &header,
            &claims,
            &jsonwebtoken::EncodingKey::from_ed_pem(private_key)?,
        )?;
        let authenticator = super::ProviderAuthenticator::from_public_keys_json(
            "test",
            "flash",
            &json!({"quota-test": public_key}).to_string(),
        )?;
        let patches = Arc::new(Mutex::new(Vec::<Value>::new()));
        let server_patches = patches.clone();
        let kube_resource = resource.clone();
        let client = Client::new(
            tower::service_fn(move |request: http::Request<Body>| {
                let resource = kube_resource.clone();
                let patches = server_patches.clone();
                async move {
                    if request.method() == http::Method::PATCH {
                        let patch: Value =
                            serde_json::from_slice(&request.into_body().collect_bytes().await?)?;
                        patches
                            .lock()
                            .map_err(|_| "patch mutex poisoned")?
                            .push(patch);
                    } else {
                        assert_eq!(request.method(), http::Method::GET);
                    }
                    Ok::<_, Box<dyn std::error::Error + Send + Sync>>(
                        http::Response::builder()
                            .status(200)
                            .body(Body::from(serde_json::to_vec(&resource)?))?,
                    )
                }
            }),
            "test",
        );
        let app = super::app_router(Arc::new(super::AppState {
            public_domain: Some("flash.example.org".into()),
            backup_snapshot_class: String::new(),
            placement: None,
            placement_slots: Arc::new(tokio::sync::Semaphore::new(4)),
            client: client.clone(),
            namespace: "test".into(),
            services: Api::namespaced(client.clone(), "test"),
            usage_records: Api::namespaced(client.clone(), "test"),
            gpu_devices: Api::all(client.clone()),
            pods: Api::namespaced(client, "test"),
            authenticator,
            exec_sessions: Arc::new(tokio::sync::Semaphore::new(0)),
            draining: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        }));
        let request = json!({"generation":4, "name":"test", "spec":resource.spec.workload,
            "quota_only":true, "policy":{"max_weekly_cpu_millicore_seconds":100,
            "max_weekly_memory_mib_seconds":200,"max_weekly_gpu_seconds":300}});
        let response = app
            .clone()
            .oneshot(
                http::Request::builder()
                    .method("PUT")
                    .uri(format!(
                        "/internal/v1/service-instances/{}",
                        claims.service_instance_id
                    ))
                    .header(http::header::AUTHORIZATION, format!("Bearer {token}"))
                    .header(http::header::CONTENT_TYPE, "application/json")
                    .body(axum::body::Body::from(serde_json::to_vec(&request)?))?,
            )
            .await?;
        assert_eq!(response.status(), http::StatusCode::ACCEPTED);
        let body: Value =
            serde_json::from_slice(&axum::body::to_bytes(response.into_body(), 65_536).await?)?;
        assert_eq!(body["status"]["phase"], "provisioning");
        {
            let patches = patches.lock().map_err(|_| "patch mutex poisoned")?;
            assert_eq!(patches.len(), 1);
            assert_eq!(patches[0]["metadata"]["resourceVersion"], "42");
            assert_eq!(
                patches[0]["spec"]["policy"]["max_weekly_cpu_millicore_seconds"],
                100
            );
            assert!(patches[0]["spec"].get("workload").is_none());
            assert!(patches[0]["spec"].get("desired_generation").is_none());
            assert!(patches[0]["spec"]["policy"]["member"].is_null());
        }
        let mut changed_workload = request.clone();
        changed_workload["spec"]["cpu_millis"] = json!(750);
        let response = app
            .clone()
            .oneshot(
                http::Request::builder()
                    .method("PUT")
                    .uri(format!(
                        "/internal/v1/service-instances/{}",
                        claims.service_instance_id
                    ))
                    .header(http::header::AUTHORIZATION, format!("Bearer {token}"))
                    .header(http::header::CONTENT_TYPE, "application/json")
                    .body(axum::body::Body::from(serde_json::to_vec(
                        &changed_workload,
                    )?))?,
            )
            .await?;
        assert_eq!(response.status(), http::StatusCode::CONFLICT);
        assert_eq!(patches.lock().map_err(|_| "patch mutex poisoned")?.len(), 1);

        let mut regular = request;
        regular["quota_only"] = json!(false);
        let response = app
            .oneshot(
                http::Request::builder()
                    .method("PUT")
                    .uri(format!(
                        "/internal/v1/service-instances/{}",
                        claims.service_instance_id
                    ))
                    .header(http::header::AUTHORIZATION, format!("Bearer {token}"))
                    .header(http::header::CONTENT_TYPE, "application/json")
                    .body(axum::body::Body::from(serde_json::to_vec(&regular)?))?,
            )
            .await?;
        assert_eq!(response.status(), http::StatusCode::SERVICE_UNAVAILABLE);
        Ok(())
    }

    #[tokio::test]
    async fn shutdown_waits_for_upgraded_exec_session_tasks()
    -> Result<(), Box<dyn std::error::Error>> {
        let sessions = std::sync::Arc::new(tokio::sync::Semaphore::new(1));
        let active = std::sync::Arc::clone(&sessions).acquire_owned().await?;
        let waiting = std::sync::Arc::clone(&sessions);
        let mut shutdown =
            tokio::spawn(async move { super::wait_for_exec_sessions(&waiting, 1).await });
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(50), &mut shutdown)
                .await
                .is_err()
        );
        drop(active);
        tokio::time::timeout(std::time::Duration::from_secs(1), shutdown).await???;
        Ok(())
    }

    fn access_fixture() -> Result<(ProviderClaims, FlashService), serde_json::Error> {
        let claims: ProviderClaims = serde_json::from_value(json!({
            "iss": "test", "aud": "flash", "sub": Uuid::from_u128(1),
            "organization_id": Uuid::from_u128(2), "project_id": Uuid::from_u128(3),
            "service_instance_id": Uuid::from_u128(7),
            "action": super::PROVIDER_LIST_CONTAINERS_ACTION,
            "generation": 4, "jti": Uuid::from_u128(5),
            "iat": 100, "nbf": 95, "exp": 160
        }))?;
        let resource = serde_json::from_value(json!({
            "metadata": {"name": super::resource_name(claims.service_instance_id)},
            "spec": {
                "desired_generation": claims.generation, "display_name": "test",
                "organization_id": claims.organization_id,
                "project_id": claims.project_id,
                "service_instance_id": claims.service_instance_id,
                "workload": {
                    "region": "heteronet-global", "image": "example.invalid/workload:test",
                    "replicas": 1, "cpu_millis": 500, "memory_mib": 256, "ports": [],
                    "exposure": {"type": "public", "traffic_mode": "forwarded",
                        "allowed_source_cidrs": [], "denied_source_cidrs": []}
                }
            },
            "status": {
                "phase": "provisioning", "observed_generation": claims.generation,
                "ready_replicas": 0, "desired_replicas": 1,
                "runtime_class": super::RUNTIME_CLASS_NAME
            }
        }))?;
        Ok((claims, resource))
    }

    #[test]
    fn gpu_management_scope_requires_nil_tenant_identity() -> Result<(), Box<dyn std::error::Error>>
    {
        let (mut claims, _) = access_fixture()?;
        claims.subject = Uuid::nil();
        claims.organization_id = Uuid::nil();
        claims.project_id = Uuid::nil();
        claims.service_instance_id = Uuid::nil();
        claims.generation = 1;
        assert!(validate_admin_claims(&claims).is_ok());
        claims.subject = Uuid::from_u128(1);
        assert!(matches!(
            validate_admin_claims(&claims),
            Err(ApiError::Forbidden)
        ));
        Ok(())
    }

    #[test]
    fn gpu_access_payload_accepts_uuid_v7_and_private_empty()
    -> Result<(), Box<dyn std::error::Error>> {
        let assigned = Uuid::parse_str("01a05ad9-b529-7573-8d7b-0123456789ab")?;
        let item: super::GpuAccessUpdateRequest = serde_json::from_value(json!({
            "management_id": "gpu-0123456789abcdef",
            "gpu_type": "nvidia-geforce-gtx-1080-ti",
            "display_name": "NVIDIA GeForce GTX 1080 Ti",
            "visibility": "private",
            "assigned_user_ids": [assigned]
        }))?;
        assert_eq!(item.assigned_user_ids, vec![assigned]);
        let isolated: super::GpuAccessUpdateRequest = serde_json::from_value(json!({
            "management_id": "gpu-fedcba9876543210",
            "gpu_type": "nvidia-geforce-gtx-1080-ti",
            "display_name": "NVIDIA GeForce GTX 1080 Ti",
            "visibility": "private",
            "assigned_user_ids": []
        }))?;
        assert!(isolated.assigned_user_ids.is_empty());
        let request_with_scheduler_state =
            serde_json::from_value::<super::GpuAccessUpdateRequest>(json!({
                "management_id": "gpu-fedcba9876543210",
                "gpu_type": "nvidia-geforce-gtx-1080-ti",
                "display_name": "NVIDIA GeForce GTX 1080 Ti",
                "visibility": "private",
                "assigned_user_ids": [],
                "available": true
            }));
        assert!(request_with_scheduler_state.is_err());
        let patch = super::gpu_access_apply_patch(&isolated);
        assert_eq!(super::GPU_ACCESS_FIELD_MANAGER, "heterocloud-owner-api");
        assert_eq!(patch["spec"]["visibility"], "private");
        assert_eq!(patch["spec"]["private_assignments"], json!([]));
        for hardware_field in [
            "node_name",
            "physical_id",
            "gpu_type",
            "model",
            "memory_mib",
        ] {
            assert!(patch["spec"].get(hardware_field).is_none());
        }
        Ok(())
    }

    #[test]
    fn gpu_management_catalog_includes_dynamic_availability()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut device = heterocloud_flash::crd::FlashGpuDevice::new(
            "gpu-0123456789abcdef",
            heterocloud_flash::crd::FlashGpuDeviceSpec {
                node_name: "example-node-5".into(),
                physical_id: "GPU-01234567-89ab-cdef-0123-456789abcdef".into(),
                gpu_type: "nvidia-geforce-gtx-1080-ti".into(),
                model: "NVIDIA GeForce GTX 1080 Ti".into(),
                memory_mib: 11_264,
                visibility: heterocloud_flash::crd::FlashGpuVisibility::Open,
                private_assignments: Vec::new(),
            },
        );
        device.status = Some(heterocloud_flash::crd::FlashGpuDeviceStatus {
            health: heterocloud_flash::crd::FlashGpuHealth::Healthy,
            ..heterocloud_flash::crd::FlashGpuDeviceStatus::default()
        });
        let item = super::management_item(&device, 100);
        assert!(item.available);
        let serialized = serde_json::to_value(item)?;
        assert_eq!(serialized["available"], true);
        assert!(serialized.get("physical_id").is_none());
        assert!(serialized.get("node_name").is_none());
        Ok(())
    }

    #[test]
    fn gpu_visibility_uses_owner_user_id_instead_of_principal_id()
    -> Result<(), Box<dyn std::error::Error>> {
        let (mut claims, _) = access_fixture()?;
        let principal_id = claims.subject;
        let owner_user_id = Uuid::parse_str("01a05ad9-b529-7573-8d7b-0123456789ab")?;
        claims.user_id = Some(owner_user_id);
        assert_ne!(principal_id, owner_user_id);
        assert_eq!(requester_user_id(&claims), Some(owner_user_id.to_string()));
        claims.user_id = None;
        assert_eq!(requester_user_id(&claims), None);
        Ok(())
    }

    #[test]
    fn usage_listing_keeps_deleted_service_counters_and_merges_live_state()
    -> Result<(), Box<dyn std::error::Error>> {
        const MONDAY: i64 = 4 * 24 * 60 * 60;
        let (_, live_service) = access_fixture()?;
        let live_id = live_service.spec.service_instance_id.clone();
        let organization_id = live_service.spec.organization_id.clone();
        let project_id = live_service.spec.project_id.clone();
        let deleted_id = Uuid::from_u128(8);
        let records = vec![
            serde_json::from_value::<heterocloud_flash::crd::FlashUsageRecord>(json!({
                "metadata": {"name": format!("flash-{live_id}")},
                "spec": {
                    "service_instance_id": live_id,
                    "organization_id": organization_id,
                    "project_id": project_id,
                    "display_name": "live",
                    "cpu_millis": 500,
                    "memory_mib": 256,
                    "gpu_count": 0,
                    "usage": {
                        "week_started_at": MONDAY,
                        "cpu_millicore_seconds": 1000,
                        "memory_mib_seconds": 2000,
                        "gpu_seconds": 0,
                        "last_metered_at": MONDAY + 100,
                        "max_cpu_millicore_seconds": 10_000,
                        "max_memory_mib_seconds": 20_000,
                        "max_gpu_seconds": 30_000
                    }
                }
            }))?,
            serde_json::from_value::<heterocloud_flash::crd::FlashUsageRecord>(json!({
                "metadata": {"name": format!("flash-{deleted_id}")},
                "spec": {
                    "service_instance_id": deleted_id,
                    "organization_id": organization_id,
                    "project_id": project_id,
                    "display_name": "deleted",
                    "cpu_millis": 250,
                    "memory_mib": 128,
                    "gpu_count": 0,
                    "usage": {
                        "week_started_at": MONDAY,
                        "cpu_millicore_seconds": 3000,
                        "memory_mib_seconds": 4000,
                        "gpu_seconds": 0,
                        "last_metered_at": MONDAY + 90,
                        "max_cpu_millicore_seconds": 10_000,
                        "max_memory_mib_seconds": 20_000,
                        "max_gpu_seconds": 30_000
                    }
                }
            }))?,
        ];

        let items = super::usage_items(vec![live_service], records, MONDAY + 120)?;
        let live = items
            .iter()
            .find(|item| item.service_instance_id.to_string() == live_id)
            .ok_or("live usage")?;
        assert!(live.active);
        assert_eq!(live.weekly_usage.cpu_millicore_seconds, 1_000);
        let deleted = items
            .iter()
            .find(|item| item.service_instance_id == deleted_id)
            .ok_or("deleted usage")?;
        assert!(!deleted.active);
        assert_eq!(deleted.ready_replicas, 0);
        assert_eq!(deleted.weekly_usage.cpu_millicore_seconds, 3_000);
        Ok(())
    }

    async fn signed_status_request(
        mut claims: ProviderClaims,
        resource: Option<FlashService>,
        uri: String,
    ) -> Result<(axum::response::Response, usize), Box<dyn std::error::Error>> {
        use kube::{Api, Client, client::Body};
        use std::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        };
        use tower::ServiceExt;
        // Test-only keypair, generated for this fixture and never used by a provider.
        let private_key = b"-----BEGIN PRIVATE KEY-----\nMC4CAQAwBQYDK2VwBCIEICKoEEWPLg2OazcyTWzBEw/mMPPXatNOUcEUWDHo2y0Y\n-----END PRIVATE KEY-----\n";
        let public_key = "-----BEGIN PUBLIC KEY-----\nMCowBQYDK2VwAyEAcBpAFx4KtN1FYwvSN0XJMWSGiAJPjzetPXEiuMX2azg=\n-----END PUBLIC KEY-----\n";
        claims.issued_at = chrono::Utc::now().timestamp();
        claims.not_before = claims.issued_at - 5;
        claims.expires_at = claims.issued_at + 60;
        let mut header = jsonwebtoken::Header::new(jsonwebtoken::Algorithm::EdDSA);
        header.kid = Some("status-test".into());
        let token = jsonwebtoken::encode(
            &header,
            &claims,
            &jsonwebtoken::EncodingKey::from_ed_pem(private_key)?,
        )?;
        let authenticator = super::ProviderAuthenticator::from_public_keys_json(
            "test",
            "flash",
            &json!({"status-test": public_key}).to_string(),
        )?;
        let reads = Arc::new(AtomicUsize::new(0));
        let server_reads = reads.clone();
        let client = Client::new(
            tower::service_fn(move |request: http::Request<Body>| {
                let reads = server_reads.clone();
                let resource = resource.clone();
                async move {
                    assert_eq!(
                        request.method(),
                        http::Method::GET,
                        "status refresh must never write"
                    );
                    reads.fetch_add(1, Ordering::SeqCst);
                    let (status, body) = if request.uri().path() == "/api/v1/namespaces/test/pods" {
                        let query = request.uri().query().ok_or("pod selector missing")?;
                        assert!(query.contains("labelSelector="));
                        // Retain the prior generation while the desired update is blocked.
                        let mut pod =
                            serde_json::to_value(pod(Uuid::from_u128(7), "Running", true)?)?;
                        pod["metadata"]["labels"]["flash.heterocloud.io/generation"] = json!("3");
                        (
                            200,
                            json!({"apiVersion": "v1", "kind": "PodList", "metadata": {}, "items": [pod]}),
                        )
                    } else if request.uri().path()
                        == "/api/v1/namespaces/test/pods/flash-workload-abc123/log"
                    {
                        let query = request.uri().query().ok_or("log query missing")?;
                        assert!(query.contains("container=workload"));
                        let params: std::collections::BTreeMap<_, _> =
                            url::form_urlencoded::parse(query.as_bytes()).collect();
                        if let Some(since) = params.get("sinceTime") {
                            assert_eq!(since, "2026-12-01T12:00:00Z");
                            assert_eq!(
                                params.get("tailLines").map(|value| value.as_ref()),
                                Some("25")
                            );
                        } else {
                            assert_eq!(
                                params.get("tailLines").map(|value| value.as_ref()),
                                Some("500")
                            );
                        }
                        assert!(query.contains("limitBytes=262144"));
                        assert!(!query.contains("follow=true"));
                        if query.contains("previous=true") {
                            (200, json!("x".repeat(super::MAX_LOG_BYTES + 1024)))
                        } else {
                            (200, json!("test-container-log"))
                        }
                    } else {
                        assert_eq!(
                            request.uri().path(),
                            format!(
                                "/apis/flash.heterocloud.io/v1alpha1/namespaces/test/flashservices/flash-{}",
                                Uuid::from_u128(7)
                            )
                        );
                        match resource {
                            Some(resource) => (200, serde_json::to_value(resource)?),
                            None => (
                                404,
                                json!({"apiVersion": "v1", "kind": "Status", "status": "Failure", "reason": "NotFound", "message": "absent", "code": 404}),
                            ),
                        }
                    };
                    Ok::<_, Box<dyn std::error::Error + Send + Sync>>(
                        http::Response::builder()
                            .status(status)
                            .body(Body::from(serde_json::to_vec(&body)?))?,
                    )
                }
            }),
            "test",
        );
        let app = super::app_router(Arc::new(super::AppState {
            public_domain: Some("flash.example.org".into()),
            backup_snapshot_class: String::new(),
            placement: None,
            placement_slots: Arc::new(tokio::sync::Semaphore::new(4)),
            client: client.clone(),
            namespace: "test".into(),
            services: Api::namespaced(client.clone(), "test"),
            usage_records: Api::namespaced(client.clone(), "test"),
            gpu_devices: Api::all(client.clone()),
            pods: Api::namespaced(client, "test"),
            authenticator,
            exec_sessions: Arc::new(tokio::sync::Semaphore::new(0)),
            draining: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        }));
        let response = app
            .oneshot(
                http::Request::builder()
                    .uri(uri)
                    .header(http::header::AUTHORIZATION, format!("Bearer {token}"))
                    .body(axum::body::Body::empty())?,
            )
            .await?;
        Ok((response, reads.load(Ordering::SeqCst)))
    }

    #[tokio::test]
    async fn signed_container_discovery_returns_retained_pods_during_failed_updates()
    -> Result<(), Box<dyn std::error::Error>> {
        let (claims, mut resource) = access_fixture()?;
        resource
            .status
            .as_mut()
            .ok_or("fixture status")?
            .observed_generation = 3;
        let uri = format!(
            "/internal/v1/service-instances/{}/containers?generation=4",
            claims.service_instance_id
        );
        for pending in [Some(resource.clone()), {
            resource.status = None;
            Some(resource)
        }] {
            let (response, reads) =
                signed_status_request(claims.clone(), pending, uri.clone()).await?;
            assert_eq!(response.status(), http::StatusCode::OK);
            assert_eq!(reads, 2);
            let body = axum::body::to_bytes(response.into_body(), 65536).await?;
            let body: Value = serde_json::from_slice(&body)?;
            assert_eq!(body["items"][0]["ready"], true);
            assert_eq!(body["items"][0]["name"], "flash-workload-abc123");
        }
        Ok(())
    }

    #[tokio::test]
    async fn logs_require_their_own_action_and_owned_service_and_pod()
    -> Result<(), Box<dyn std::error::Error>> {
        let (mut claims, resource) = access_fixture()?;
        let uri = format!(
            "/internal/v1/service-instances/{}/logs?generation=4",
            claims.service_instance_id
        );
        let (response, reads) =
            signed_status_request(claims.clone(), Some(resource.clone()), uri.clone()).await?;
        assert_eq!(response.status(), http::StatusCode::UNAUTHORIZED);
        assert_eq!(reads, 0);

        claims.action = super::PROVIDER_GET_LOGS_ACTION.into();
        let mut wrong_account = claims.clone();
        wrong_account.organization_id = Uuid::from_u128(99);
        let (response, reads) =
            signed_status_request(wrong_account, Some(resource.clone()), uri.clone()).await?;
        assert_eq!(response.status(), http::StatusCode::FORBIDDEN);
        assert_eq!(reads, 1);

        let (response, reads) = signed_status_request(
            claims.clone(),
            Some(resource.clone()),
            format!("{uri}&pod=another-service-pod"),
        )
        .await?;
        assert_eq!(response.status(), http::StatusCode::NOT_FOUND);
        assert_eq!(reads, 2);

        let (response, reads) = signed_status_request(
            claims.clone(),
            Some(resource.clone()),
            format!("{uri}&pod=flash-workload-abc123"),
        )
        .await?;
        assert_eq!(response.status(), http::StatusCode::OK);
        assert_eq!(
            response
                .headers()
                .get(http::header::CACHE_CONTROL)
                .and_then(|v| v.to_str().ok()),
            Some("no-store")
        );
        assert_eq!(reads, 3);
        let body: Value =
            serde_json::from_slice(&axum::body::to_bytes(response.into_body(), 65536).await?)?;
        assert_eq!(body["items"][0]["name"], "flash-workload-abc123");
        assert_eq!(body["text"], "\"test-container-log\"");

        let (response, reads) = signed_status_request(
            claims.clone(),
            Some(resource.clone()),
            format!(
                "{uri}&pod=flash-workload-abc123&tail_lines=25&since_time=2026-12-01T12%3A00%3A00Z"
            ),
        )
        .await?;
        assert_eq!(response.status(), http::StatusCode::OK);
        assert_eq!(reads, 3);

        let (response, reads) = signed_status_request(
            claims.clone(),
            Some(resource.clone()),
            format!("{uri}&pod=flash-workload-abc123&tail_lines=501"),
        )
        .await?;
        assert_eq!(response.status(), http::StatusCode::BAD_REQUEST);
        assert_eq!(reads, 0);

        let (response, _) = signed_status_request(
            claims,
            Some(resource),
            format!("{uri}&pod=flash-workload-abc123&previous=true"),
        )
        .await?;
        let body: Value = serde_json::from_slice(
            &axum::body::to_bytes(response.into_body(), 2 * super::MAX_LOG_BYTES).await?,
        )?;
        assert_eq!(body["truncated"], true);
        assert_eq!(
            body["text"].as_str().ok_or("text")?.len(),
            super::MAX_LOG_BYTES
        );
        Ok(())
    }

    #[tokio::test]
    async fn signed_status_returns_raw_current_status_in_all_phases_without_writes()
    -> Result<(), Box<dyn std::error::Error>> {
        let (mut claims, resource) = access_fixture()?;
        claims.action = super::PROVIDER_STATUS_GET_ACTION.into();
        let uri = format!(
            "/internal/v1/service-instances/{}?generation=4",
            claims.service_instance_id
        );
        for phase in ["provisioning", "error", "ready"] {
            for count in [1, 7] {
                let mut value = serde_json::to_value(&resource)?;
                value["status"]["phase"] = json!(phase);
                value["status"]["ready_replicas"] = json!(count);
                value["status"]["desired_replicas"] = json!(count);
                let resource: FlashService = serde_json::from_value(value)?;
                let expected = serde_json::to_value(&resource.status)?;
                let (response, reads) =
                    signed_status_request(claims.clone(), Some(resource), uri.clone()).await?;
                assert_eq!(response.status(), http::StatusCode::OK);
                assert_eq!(reads, 1);
                let body = axum::body::to_bytes(response.into_body(), 65536).await?;
                assert_eq!(serde_json::from_slice::<Value>(&body)?, expected);
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn signed_status_requires_its_own_action_and_exact_command_scope()
    -> Result<(), Box<dyn std::error::Error>> {
        let (mut claims, resource) = access_fixture()?;
        let uri = format!(
            "/internal/v1/service-instances/{}?generation=4",
            claims.service_instance_id
        );
        for action in [
            super::PROVIDER_EXEC_ACTION,
            super::PROVIDER_LIST_CONTAINERS_ACTION,
            super::PROVIDER_RECONCILE_ACTION,
            super::PROVIDER_DELETE_ACTION,
        ] {
            claims.action = action.into();
            let (response, reads) =
                signed_status_request(claims.clone(), Some(resource.clone()), uri.clone()).await?;
            assert_eq!(response.status(), http::StatusCode::UNAUTHORIZED);
            assert_eq!(reads, 0);
        }
        claims.action = super::PROVIDER_STATUS_GET_ACTION.into();
        for bad_uri in [
            format!(
                "/internal/v1/service-instances/{}?generation=4",
                Uuid::from_u128(8)
            ),
            format!(
                "/internal/v1/service-instances/{}?generation=5",
                claims.service_instance_id
            ),
        ] {
            let (response, reads) =
                signed_status_request(claims.clone(), Some(resource.clone()), bad_uri).await?;
            assert_eq!(response.status(), http::StatusCode::FORBIDDEN);
            assert_eq!(reads, 0);
        }
        for bad_uri in [
            format!(
                "/internal/v1/service-instances/{}",
                claims.service_instance_id
            ),
            format!("{uri}&unexpected=true"),
        ] {
            let (response, reads) =
                signed_status_request(claims.clone(), Some(resource.clone()), bad_uri).await?;
            assert_eq!(response.status(), http::StatusCode::BAD_REQUEST);
            assert_eq!(reads, 0);
        }
        Ok(())
    }

    #[tokio::test]
    async fn signed_status_rejects_tenant_deletion_and_stale_status()
    -> Result<(), Box<dyn std::error::Error>> {
        let (mut claims, resource) = access_fixture()?;
        claims.action = super::PROVIDER_STATUS_GET_ACTION.into();
        let uri = format!(
            "/internal/v1/service-instances/{}?generation=4",
            claims.service_instance_id
        );
        for (section, field, replacement, expected) in [
            (
                "spec",
                "service_instance_id",
                json!(Uuid::from_u128(8)),
                403,
            ),
            ("spec", "organization_id", json!(Uuid::from_u128(8)), 403),
            ("spec", "project_id", json!(Uuid::from_u128(8)), 403),
            (
                "metadata",
                "deletionTimestamp",
                json!("2026-08-21T00:00:00Z"),
                403,
            ),
            ("spec", "desired_generation", json!(3), 409),
            ("spec", "desired_generation", json!(5), 409),
            ("status", "observed_generation", json!(3), 503),
            ("status", "observed_generation", json!(5), 503),
        ] {
            let mut value = serde_json::to_value(&resource)?;
            value[section][field] = replacement;
            let (response, reads) = signed_status_request(
                claims.clone(),
                Some(serde_json::from_value(value)?),
                uri.clone(),
            )
            .await?;
            assert_eq!(response.status().as_u16(), expected, "{section}.{field}");
            assert_eq!(reads, 1);
            if expected == 503 {
                assert_eq!(response.headers()[http::header::RETRY_AFTER], "2");
            }
        }
        let mut missing_status = resource;
        missing_status.status = None;
        let (response, reads) =
            signed_status_request(claims.clone(), Some(missing_status), uri.clone()).await?;
        assert_eq!(response.status(), http::StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(reads, 1);
        let (response, reads) = signed_status_request(claims, None, uri).await?;
        assert_eq!(response.status(), http::StatusCode::NOT_FOUND);
        assert_eq!(reads, 1);
        Ok(())
    }

    #[test]
    fn diagnostics_scope_accepts_current_non_ready_resources()
    -> Result<(), Box<dyn std::error::Error>> {
        let (claims, resource) = access_fixture()?;
        for phase in ["provisioning", "error", "ready"] {
            let mut value = serde_json::to_value(&resource)?;
            value["status"]["phase"] = json!(phase);
            let resource = serde_json::from_value(value)?;
            validate_resource_access(
                &resource,
                &claims,
                claims.service_instance_id,
                claims.generation,
            )?;
        }
        Ok(())
    }

    #[test]
    fn diagnostics_scope_rejects_tenant_generation_and_deletion_mismatches()
    -> Result<(), Box<dyn std::error::Error>> {
        let (claims, resource) = access_fixture()?;
        for (section, field, replacement) in [
            ("spec", "service_instance_id", json!(Uuid::from_u128(8))),
            ("spec", "organization_id", json!(Uuid::from_u128(8))),
            ("spec", "project_id", json!(Uuid::from_u128(8))),
            ("spec", "desired_generation", json!(3)),
            ("spec", "desired_generation", json!(5)),
            (
                "metadata",
                "deletionTimestamp",
                json!("2026-08-21T00:00:00Z"),
            ),
        ] {
            let mut value = serde_json::to_value(&resource)?;
            value[section][field] = replacement;
            let resource = serde_json::from_value(value)?;
            assert!(
                matches!(
                    validate_resource_access(
                        &resource,
                        &claims,
                        claims.service_instance_id,
                        claims.generation,
                    ),
                    Err(ApiError::Forbidden)
                ),
                "{section}.{field}"
            );
        }
        assert!(matches!(
            validate_command(&claims, Uuid::from_u128(8), claims.generation),
            Err(ApiError::Forbidden)
        ));
        for generation in [claims.generation - 1, claims.generation + 1] {
            assert!(matches!(
                validate_command(&claims, claims.service_instance_id, generation),
                Err(ApiError::Forbidden)
            ));
        }
        Ok(())
    }

    #[test]
    fn diagnostics_remain_available_before_reconciliation_observes_an_update()
    -> Result<(), Box<dyn std::error::Error>> {
        let (claims, mut resource) = access_fixture()?;
        for observed in [0, claims.generation - 1, claims.generation + 1] {
            resource
                .status
                .as_mut()
                .ok_or("fixture status")?
                .observed_generation = observed;
            validate_resource_access(
                &resource,
                &claims,
                claims.service_instance_id,
                claims.generation,
            )?;
        }
        resource.status = None;
        validate_resource_access(
            &resource,
            &claims,
            claims.service_instance_id,
            claims.generation,
        )?;
        Ok(())
    }

    fn pod(instance_id: Uuid, phase: &str, ready: bool) -> Result<Pod, serde_json::Error> {
        serde_json::from_value(json!({
            "metadata": {
                "name": "flash-workload-abc123",
                "labels": {"flash.heterocloud.io/instance": instance_id.to_string()}
            },
            "status": {
                "phase": phase,
                "conditions": [
                    {"type": "Ready", "status": "False"},
                    {"type": "ContainersReady", "status": if ready { "True" } else { "False" }}
                ],
                "containerStatuses": [{
                    "name": "workload",
                    "image": "example.invalid/workload:test",
                    "imageID": "",
                    "ready": ready,
                    "restartCount": 0,
                    "started": true,
                    "state": {"running": {"startedAt": "2026-08-21T00:00:00Z"}}
                }]
            }
        }))
    }

    #[test]
    fn retained_pod_generation_remains_listable_and_executable()
    -> Result<(), Box<dyn std::error::Error>> {
        let instance_id = Uuid::from_u128(7);
        let mut retained = pod(instance_id, "Running", true)?;
        retained
            .metadata
            .labels
            .as_mut()
            .ok_or("labels")?
            .insert("flash.heterocloud.io/generation".into(), "1".into());
        assert_eq!(
            super::service_pod_selector(instance_id).label_selector,
            Some(format!("flash.heterocloud.io/instance={instance_id}"))
        );
        assert!(pod_belongs_to_service(&retained, instance_id));
        assert!(pod_can_exec(&retained));
        assert!(container_summary(retained).ok_or("summary")?.ready);
        Ok(())
    }

    #[test]
    fn exec_allows_owned_running_workload_without_readiness()
    -> Result<(), Box<dyn std::error::Error>> {
        let instance_id = Uuid::from_u128(7);
        let ready = pod(instance_id, "Running", true)?;
        assert!(pod_belongs_to_service(&ready, instance_id));
        assert!(pod_can_exec(&ready));
        assert!(!pod_belongs_to_service(&ready, Uuid::from_u128(8)));
        assert!(pod_can_exec(&pod(instance_id, "Running", false)?));
        let mut unowned = ready;
        unowned.metadata.labels = None;
        assert!(!pod_belongs_to_service(&unowned, instance_id));
        Ok(())
    }

    #[test]
    fn exec_rejects_non_running_missing_and_terminating_workloads()
    -> Result<(), Box<dyn std::error::Error>> {
        let instance_id = Uuid::from_u128(7);
        for phase in ["Pending", "Succeeded", "Failed", "Unknown"] {
            assert!(!pod_can_exec(&pod(instance_id, phase, true)?));
        }
        let base = serde_json::to_value(pod(instance_id, "Running", true)?)?;
        for state in [
            json!({"waiting": {"reason": "CrashLoopBackOff"}}),
            json!({"terminated": {"exitCode": 0}}),
            json!({}),
            Value::Null,
        ] {
            let mut value = base.clone();
            value["status"]["containerStatuses"][0]["state"] = state;
            assert!(!pod_can_exec(&serde_json::from_value(value)?));
        }
        for (section, field, replacement) in [
            (
                "metadata",
                "deletionTimestamp",
                json!("2026-08-21T00:00:00Z"),
            ),
            ("status", "containerStatuses", json!([])),
            ("status", "containerStatuses", Value::Null),
            ("status", "phase", Value::Null),
        ] {
            let mut value = base.clone();
            value[section][field] = replacement;
            assert!(!pod_can_exec(&serde_json::from_value(value)?));
        }
        let mut value = base;
        value["status"]["containerStatuses"][0]["name"] = json!("sidecar");
        assert!(!pod_can_exec(&serde_json::from_value(value.clone())?));
        value["status"] = Value::Null;
        assert!(!pod_can_exec(&serde_json::from_value(value)?));
        Ok(())
    }

    #[test]
    fn container_list_reports_exec_capability() -> Result<(), Box<dyn std::error::Error>> {
        let instance_id = Uuid::from_u128(9);
        for ready in [true, false] {
            let summary = container_summary(pod(instance_id, "Running", ready)?)
                .ok_or("named pod must have a summary")?;
            assert_eq!(summary.name, "flash-workload-abc123");
            assert_eq!(summary.phase, "Running");
            assert!(summary.ready);
        }
        let base = serde_json::to_value(pod(instance_id, "Running", true)?)?;
        for pointer in [
            "/metadata/deletionTimestamp",
            "/status/phase",
            "/status/containerStatuses/0/state",
        ] {
            let mut value = base.clone();
            match pointer {
                "/metadata/deletionTimestamp" => {
                    value["metadata"]["deletionTimestamp"] = json!("2026-08-21T00:00:00Z");
                }
                "/status/phase" => value["status"]["phase"] = json!("Pending"),
                _ => {
                    value["status"]["containerStatuses"][0]["state"] =
                        json!({"terminated": {"exitCode": 0}})
                }
            }
            let summary = container_summary(serde_json::from_value(value)?)
                .ok_or("named pod must have a summary")?;
            assert!(!summary.ready, "{pointer}");
        }
        Ok(())
    }

    #[test]
    fn terminal_resize_control_is_strict() {
        assert!(matches!(
            serde_json::from_value::<TerminalControl>(
                json!({"type": "resize", "cols": 120, "rows": 40})
            ),
            Ok(TerminalControl::Resize {
                cols: 120,
                rows: 40
            })
        ));
        assert!(
            serde_json::from_value::<TerminalControl>(
                json!({"type": "resize", "cols": 120, "rows": 40, "command": "id"})
            )
            .is_err()
        );
    }

    #[test]
    fn exec_shell_uses_utf8_truecolor_terminal_environment() {
        assert!(EXEC_SHELL_SCRIPT.contains("TERM=xterm-256color"));
        assert!(EXEC_SHELL_SCRIPT.contains("COLORTERM=truecolor"));
        assert!(EXEC_SHELL_SCRIPT.contains("LANG=C.UTF-8"));
        assert!(EXEC_SHELL_SCRIPT.contains("LC_ALL=C.UTF-8"));
        assert!(EXEC_SHELL_SCRIPT.contains("NPM_CONFIG_PREFIX=/root/.local"));
        assert!(EXEC_SHELL_SCRIPT.contains("cd /root"));
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CustomDomainWrite {
    hostname: String,
    binding_id: Uuid,
    verification_value: String,
}

async fn domain_service(
    state: &AppState,
    headers: &HeaderMap,
    id: Uuid,
    action: &str,
) -> Result<FlashService, ApiError> {
    let claims = state.authenticator.authenticate(headers, action)?;
    validate_command(&claims, id, claims.generation)?;
    let service = state.services.get(&resource_name(id)).await?;
    validate_resource_access(&service, &claims, id, claims.generation)?;
    if service.metadata.deletion_timestamp.is_some() {
        return Err(ApiError::Conflict("Service is deleting".into()));
    }
    Ok(service)
}

async fn list_custom_domains(
    State(state): State<Arc<AppState>>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
) -> Result<impl IntoResponse, ApiError> {
    let service = domain_service(
        &state,
        &headers,
        id,
        heterocloud_flash::custom_domains::LIST_ACTION,
    )
    .await?;
    let items = heterocloud_flash::custom_domains::status_view(
        state.client.clone(),
        &state.namespace,
        &service,
    )
    .await
    .map_err(|_| ApiError::NotReady)?;
    Ok(Json(json!({"items":items})))
}

async fn add_custom_domain(
    State(state): State<Arc<AppState>>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
    Json(request): Json<CustomDomainWrite>,
) -> Result<impl IntoResponse, ApiError> {
    use heterocloud_flash::{
        custom_domains::{self, FlashDomain, FlashDomainSpec},
        domain::{EndpointMode, ExposureType, TrafficMode},
    };
    let service = domain_service(&state, &headers, id, custom_domains::WRITE_ACTION).await?;
    custom_domains::validate_hostname(&request.hostname)
        .map_err(|_| ApiError::BadRequest("Invalid public domain hostname".into()))?;
    let exposure = &service.spec.workload.exposure;
    if exposure.kind != ExposureType::Public
        || exposure.endpoint_mode != EndpointMode::Web
        || exposure.traffic_mode != TrafficMode::Forwarded
    {
        return Err(ApiError::BadRequest(
            "Custom domains require public HTTP/HTTPS".into(),
        ));
    }
    let public = state
        .public_domain
        .as_deref()
        .ok_or_else(|| ApiError::BadRequest("Provider public domain is not configured".into()))?;
    if request.hostname == public || request.hostname.ends_with(&format!(".{public}")) {
        return Err(ApiError::BadRequest(
            "Managed Flash hostnames cannot be registered as custom domains".into(),
        ));
    }
    if request.verification_value.len() > 160
        || !request
            .verification_value
            .starts_with("heterocloud-domain=")
        || request.verification_value.chars().any(char::is_control)
    {
        return Err(ApiError::BadRequest(
            "Invalid domain verification marker".into(),
        ));
    }
    let api = Api::<FlashDomain>::namespaced(state.client.clone(), &state.namespace);
    let name = custom_domains::resource_name(&request.hostname);
    if let Some(existing) = api.get_opt(&name).await? {
        if !custom_domains::owned_by(&existing, &service)
            || existing.metadata.deletion_timestamp.is_some()
            || existing.spec.binding_id != request.binding_id.to_string()
        {
            return Err(ApiError::Conflict(
                "Domain is assigned or still being removed".into(),
            ));
        }
        return Ok((StatusCode::ACCEPTED, Json(json!({"registered":true}))));
    }
    let owner = service
        .controller_owner_ref(&())
        .ok_or(ApiError::NotReady)?;
    let mut alias = FlashDomain::new(
        &name,
        FlashDomainSpec {
            hostname: request.hostname,
            cname_target: format!("f-{id}.{public}"),
            binding_id: request.binding_id.to_string(),
            verification_value: request.verification_value,
            service_instance_id: id.to_string(),
            organization_id: service.spec.organization_id.clone(),
            project_id: service.spec.project_id.clone(),
            service_uid: service.metadata.uid.clone().ok_or(ApiError::NotReady)?,
        },
    );
    alias.metadata.owner_references = Some(vec![owner]);
    alias.metadata.labels = Some(BTreeMap::from([
        ("flash.heterocloud.io/instance".into(), id.to_string()),
        (
            "flash.heterocloud.io/organization".into(),
            service.spec.organization_id,
        ),
        (
            "flash.heterocloud.io/project".into(),
            service.spec.project_id,
        ),
    ]));
    api.create(&kube::api::PostParams::default(), &alias)
        .await?;
    Ok((StatusCode::ACCEPTED, Json(json!({"registered":true}))))
}

async fn remove_custom_domain(
    State(state): State<Arc<AppState>>,
    Path((id, hostname)): Path<(Uuid, String)>,
    headers: HeaderMap,
) -> Result<StatusCode, ApiError> {
    use heterocloud_flash::custom_domains::{self, FlashDomain};
    let service = domain_service(&state, &headers, id, custom_domains::WRITE_ACTION).await?;
    custom_domains::validate_hostname(&hostname)
        .map_err(|_| ApiError::BadRequest("Invalid hostname".into()))?;
    let api = Api::<FlashDomain>::namespaced(state.client.clone(), &state.namespace);
    let name = custom_domains::resource_name(&hostname);
    let Some(alias) = api.get_opt(&name).await? else {
        return Ok(StatusCode::NO_CONTENT);
    };
    if !custom_domains::owned_by(&alias, &service) {
        return Err(ApiError::Forbidden);
    }
    if alias.metadata.deletion_timestamp.is_none() {
        api.delete(&name, &DeleteParams::default()).await?;
    }
    Ok(StatusCode::ACCEPTED)
}
