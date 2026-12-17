use std::{
    collections::{BTreeMap, BTreeSet},
    env, fs,
    sync::Arc,
    time::Duration,
};

use anyhow::{Context, Result};
use chrono::Utc;
use futures_util::StreamExt;
use ipnet::IpNet;
use k8s_openapi::{
    api::{
        apps::v1::Deployment,
        autoscaling::v2::HorizontalPodAutoscaler,
        core::v1::{Node, PersistentVolumeClaim, Pod, Secret, Service, ServiceAccount},
        networking::v1::NetworkPolicy,
    },
    apimachinery::pkg::apis::meta::v1::{ManagedFieldsEntry, OwnerReference},
};
use kube::{
    Api, Client, Resource, ResourceExt,
    api::{DeleteParams, ListParams, Patch, PatchParams},
    runtime::{
        controller::{Action, Controller},
        reflector::ObjectRef,
        watcher,
    },
};
use serde::Deserialize;
use serde_json::{Value, json};
use thiserror::Error;
use tracing::{error, info, warn};
use uuid::Uuid;

use crate::{
    GPU_READY_LABEL, GPU_RESOURCE_NAME, LOAD_BALANCER_CLASS, TRAFFIC_MODE_ANNOTATION,
    crd::{
        FlashEndpoint, FlashGpuAssignment, FlashGpuDevice, FlashGpuHealth, FlashGpuJob,
        FlashGpuJobPhase, FlashGpuJobSpec, FlashGpuSchedulingStatus, FlashGpuWeeklyUsage,
        FlashService, FlashServicePhase, FlashServiceStatus, FlashUsageRecord,
        FlashUsageRecordSpec, FlashWeeklyUsage,
    },
    domain::{EndpointMode, ExposureType, TrafficMode, ValidationError},
    gpu_scheduler::{device_visible_to, gpu_device_available, run_gpu_scheduler},
    image::{GIB_BYTES, ImageInspection, ImageInspectionError, ImageInspector},
    lb_auth::{self, SecurityPolicy},
    web::{
        GATEWAY_NAME, GATEWAY_NAMESPACE, GATEWAY_SECTION, HTTPRoute, PROXY_NAMESPACE,
        route_is_ready,
    },
    workload_runtime_class,
};

const FIELD_MANAGER: &str = "heterocloud-flash-controller";
const REPLICAS_MANAGER: &str = "heterocloud-flash-replicas";
const DNS_HOSTNAME: &str = "external-dns.alpha.kubernetes.io/hostname";
const DNS_PUBLISH_LABEL: &str = "dns.heterocloud.io/publish";
const GENERATION_LABEL: &str = "flash.heterocloud.io/generation";
const TEMPLATE_OBSERVED_GENERATION: &str = "flash.heterocloud.io/template-observed-generation";
pub const LAST_ACTIVITY_ANNOTATION: &str = "flash.heterocloud.io/last-activity-at";
const ASSIGNED_NODES_ANNOTATION: &str = "networking.heteronetwork.io/assigned-nodes";
const PERSISTENT_HOME_VOLUME: &str = "persistent-home";
const PERSISTENT_HOME_MOUNT_PATH: &str = "/root";
const SECRET_HELPER_VOLUME: &str = "flash-secret-launcher";
const SECRET_HELPER_MOUNT: &str = "/run/flash-helper";
const MIB_BYTES: u64 = 1024 * 1024;
const MIN_PERSISTENT_STORAGE_BYTES: u64 = 64 * MIB_BYTES;
const MIN_ROOTFS_STORAGE_BYTES: u64 = 64 * MIB_BYTES;
const MAX_ROOTFS_STORAGE_BYTES: u64 = GIB_BYTES;
const MAX_ADMIN_VOLUME_MOUNTS_PER_SERVICE: usize = 8;

/// Zone placement is an operator policy, not a claim that sites are independent.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum ZoneSpreadMode {
    Disabled,
    #[default]
    Preferred,
    Required,
}

impl ZoneSpreadMode {
    pub fn parse(value: &str) -> Result<Self> {
        Self::parse_named(value, "FLASH_ZONE_SPREAD")
    }

    pub fn parse_named(value: &str, name: &str) -> Result<Self> {
        match value {
            "disabled" => Ok(Self::Disabled),
            "preferred" => Ok(Self::Preferred),
            "required" => Ok(Self::Required),
            _ => anyhow::bail!("{name} must be disabled, preferred, or required"),
        }
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AdminVolumeMount {
    pub name: String,
    pub claim_name: String,
    pub mount_path: String,
    #[serde(default)]
    pub read_only: bool,
}

pub type AdminVolumeMounts = BTreeMap<String, Vec<AdminVolumeMount>>;

pub fn validate_admin_volume_mounts(mounts: &AdminVolumeMounts) -> Result<()> {
    if mounts.len() > 256 {
        anyhow::bail!("admin volume mounts must target at most 256 services");
    }
    for (service_instance_id, service_mounts) in mounts {
        Uuid::parse_str(service_instance_id)
            .with_context(|| format!("invalid admin volume service ID {service_instance_id}"))?;
        if service_mounts.is_empty() || service_mounts.len() > MAX_ADMIN_VOLUME_MOUNTS_PER_SERVICE {
            anyhow::bail!(
                "admin volume service {service_instance_id} must contain between one and {MAX_ADMIN_VOLUME_MOUNTS_PER_SERVICE} mounts"
            );
        }
        let mut names = BTreeSet::new();
        let mut paths = BTreeSet::new();
        for mount in service_mounts {
            if mount.name == PERSISTENT_HOME_VOLUME || !valid_dns_subdomain(&mount.name, 63) {
                anyhow::bail!("invalid admin volume name for service {service_instance_id}");
            }
            if !valid_dns_subdomain(&mount.claim_name, 253) {
                anyhow::bail!("invalid admin volume claim for service {service_instance_id}");
            }
            if !valid_admin_mount_path(&mount.mount_path) {
                anyhow::bail!("invalid admin volume path for service {service_instance_id}");
            }
            if !names.insert(&mount.name) || !paths.insert(&mount.mount_path) {
                anyhow::bail!(
                    "duplicate admin volume name or path for service {service_instance_id}"
                );
            }
        }
    }
    Ok(())
}

fn valid_dns_subdomain(value: &str, maximum: usize) -> bool {
    !value.is_empty()
        && value.len() <= maximum
        && value.split('.').all(|label| {
            !label.is_empty()
                && label.len() <= 63
                && label
                    .as_bytes()
                    .first()
                    .is_some_and(u8::is_ascii_alphanumeric)
                && label
                    .as_bytes()
                    .last()
                    .is_some_and(u8::is_ascii_alphanumeric)
                && label.bytes().all(|character| {
                    character.is_ascii_lowercase()
                        || character.is_ascii_digit()
                        || character == b'-'
                })
        })
}

fn valid_admin_mount_path(value: &str) -> bool {
    (value.starts_with("/root/") || value.starts_with("/mnt/"))
        && value.len() <= 4_096
        && !value.contains("//")
        && value
            .split('/')
            .skip(1)
            .all(|component| !component.is_empty() && component != "." && component != "..")
}

#[derive(Clone)]
pub struct PlacementConfig {
    capacity: Option<crate::capacity::CapacityClient>,
    image_inspector: ImageInspector,
    helper_image: String,
    registry_pull_secret: Option<String>,
    persistent_storage_class: Option<String>,
    admin_volume_mounts: AdminVolumeMounts,
    workload_identity_endpoint: Option<String>,
    zone_spread: ZoneSpreadMode,
    network_spread: ZoneSpreadMode,
}

impl PlacementConfig {
    pub fn from_env() -> Result<Self> {
        let optional = |name| {
            env::var(name)
                .ok()
                .map(|value| value.trim().to_owned())
                .filter(|value| !value.is_empty())
        };
        let helper_image =
            env::var("FLASH_HELPER_IMAGE").context("FLASH_HELPER_IMAGE is required")?;
        let registry_pull_secret = optional("FLASH_REGISTRY_PULL_SECRET");
        let image_inspector = match (
            optional("FLASH_REGISTRY_HOST"),
            optional("FLASH_REGISTRY_USERNAME"),
            optional("FLASH_REGISTRY_PASSWORD_FILE"),
            &registry_pull_secret,
        ) {
            (Some(host), Some(username), Some(password_file), Some(_)) => {
                anyhow::ensure!(
                    !host.contains('/') && !host.chars().any(char::is_whitespace),
                    "FLASH_REGISTRY_HOST must be a registry host without a URL scheme"
                );
                let password = fs::read_to_string(&password_file)
                    .with_context(|| format!("read registry password from {password_file}"))?;
                let password = password.trim_end_matches(['\r', '\n']);
                anyhow::ensure!(!password.is_empty(), "registry password must not be empty");
                ImageInspector::with_basic_auth(host, username, password.to_owned())
            }
            (None, None, None, None) => ImageInspector::new(),
            _ => anyhow::bail!(
                "registry host, credentials, and workload pull secret must be configured together"
            ),
        };
        let admin_volume_mounts = optional("FLASH_ADMIN_VOLUME_MOUNTS_JSON")
            .map(|value| serde_json::from_str::<AdminVolumeMounts>(&value))
            .transpose()
            .context("FLASH_ADMIN_VOLUME_MOUNTS_JSON is invalid")?
            .unwrap_or_default();
        validate_admin_volume_mounts(&admin_volume_mounts)?;
        let workload_identity_endpoint = optional("FLASH_WORKLOAD_IDENTITY_ENDPOINT");
        if let Some(endpoint) = &workload_identity_endpoint {
            let url = url::Url::parse(endpoint).context("invalid workload identity endpoint")?;
            anyhow::ensure!(
                url.scheme() == "https"
                    && url.host_str().is_some()
                    && url.username().is_empty()
                    && url.password().is_none()
                    && url.query().is_none()
                    && url.fragment().is_none(),
                "workload identity endpoint must be HTTPS without credentials/query/fragment"
            );
        }
        Ok(Self {
            capacity: crate::capacity::CapacityClient::from_env()?,
            image_inspector,
            helper_image,
            registry_pull_secret,
            persistent_storage_class: optional("FLASH_PERSISTENT_STORAGE_CLASS"),
            admin_volume_mounts,
            workload_identity_endpoint,
            zone_spread: ZoneSpreadMode::parse(
                &optional("FLASH_ZONE_SPREAD").unwrap_or_else(|| "preferred".into()),
            )?,
            network_spread: ZoneSpreadMode::parse_named(
                &optional("FLASH_NETWORK_SPREAD").unwrap_or_else(|| "preferred".into()),
                "FLASH_NETWORK_SPREAD",
            )?,
        })
    }

    fn workload_deployment(
        &self,
        flash: &FlashService,
        owner: &OwnerReference,
        image: &ImageInspection,
        rootfs_bytes: u64,
        home_claim: Option<&str>,
        gpu_assignment: Option<&FlashGpuAssignment>,
    ) -> Result<Deployment, ReconcileError> {
        desired_deployment(
            flash,
            owner,
            &image.resolved_image,
            rootfs_bytes,
            DeploymentOptions {
                image_entrypoint: &image.image_entrypoint,
                image_cmd: &image.image_cmd,
                image_architecture: Some(&image.architecture),
                helper_image: Some(&self.helper_image),
                persistent_volume_claim: home_claim,
                registry_pull_secret: self.registry_pull_secret.as_deref(),
                admin_volume_mounts: self
                    .admin_volume_mounts
                    .get(&flash.spec.service_instance_id)
                    .map(Vec::as_slice)
                    .unwrap_or_default(),
                gpu_assignment,
                workload_identity_endpoint: self.workload_identity_endpoint.as_deref(),
                zone_spread: self.zone_spread,
                network_spread: self.network_spread,
            },
        )
    }

    /// Estimate placement for the proposed workload using read-only API calls.
    pub async fn preview(
        &self,
        client: &Client,
        namespace: &str,
        flash: &FlashService,
        existing: Option<&FlashService>,
    ) -> Result<PlacementVerdict> {
        let Some(capacity) = &self.capacity else {
            return Ok(PlacementVerdict::unavailable());
        };
        let name = flash.name_any();
        let workload = &flash.spec.workload;
        let budget = u64::from(workload.ephemeral_storage_gib) * GIB_BYTES;
        let services = Api::namespaced(client.clone(), namespace);
        let image = if let Some(image) =
            existing.and_then(|old| verified_image_from_peer(flash, old, budget))
        {
            image
        } else {
            match tokio::time::timeout(
                Duration::from_secs(8),
                self.image_inspector.inspect(&workload.image, budget),
            )
            .await
            {
                Ok(Ok(image)) => image,
                Ok(Err(ImageInspectionError::DiskLimitExceeded { .. })) => {
                    return Ok(PlacementVerdict::Blocked {
                        reason: "image_exceeds_disk_budget",
                    });
                }
                Ok(Err(error)) if error.blocks_placement() => {
                    return Ok(PlacementVerdict::Blocked {
                        reason: "image_unavailable",
                    });
                }
                Ok(Err(error)) if !error.allows_verified_cache() => {
                    return Ok(PlacementVerdict::Unavailable {
                        reason: "image_capacity_unknown",
                    });
                }
                _ => {
                    let Some(image) =
                        verified_peer_image_inspection(&services, flash, budget).await?
                    else {
                        return Ok(PlacementVerdict::Unavailable {
                            reason: "image_capacity_unknown",
                        });
                    };
                    image
                }
            }
        };
        let claims = Api::<PersistentVolumeClaim>::namespaced(client.clone(), namespace);
        let existing_storage = if self.persistent_storage_class.is_some() && existing.is_some() {
            claims
                .get_opt(&format!("{name}-home"))
                .await?
                .as_ref()
                .map(claim_storage)
                .transpose()?
        } else {
            None
        };
        let stateless = workload
            .deployment
            .as_ref()
            .is_some_and(|policy| policy.stateless);
        let home_class = self
            .persistent_storage_class
            .as_deref()
            .filter(|_| !stateless || existing_storage.is_some());
        let storage = match storage_allocation_retaining(
            image.writable_storage_bytes,
            home_class.is_some(),
            workload.rootfs_storage_gib,
            workload.persistent_storage_gib,
            existing_storage.map_or(0, |(requested, _)| requested),
        ) {
            Ok(storage) => storage,
            Err(ReconcileError::PersistentStorageCannotShrink) => {
                return Ok(PlacementVerdict::Blocked {
                    reason: "persistent_disk_cannot_shrink",
                });
            }
            Err(ReconcileError::PersistentStorageUnavailable) => {
                return Ok(PlacementVerdict::Blocked {
                    reason: "persistent_storage_unavailable",
                });
            }
            Err(_) => {
                return Ok(PlacementVerdict::Blocked {
                    reason: "invalid_disk_layout",
                });
            }
        };
        // Used only to construct the same manifests the controller would use.
        let owner = OwnerReference {
            api_version: "flash.heterocloud.io/v1alpha1".into(),
            kind: "FlashService".into(),
            name: name.clone(),
            uid: flash.spec.service_instance_id.clone(),
            controller: Some(true),
            block_owner_deletion: Some(true),
        };
        let claim = home_class
            .map(|class| {
                desired_persistent_volume_claim(flash, &owner, class, storage.persistent_bytes)
            })
            .transpose()?;
        if let Some(claim) = &claim
            && claim_needs_storage_update(existing_storage, storage.persistent_bytes)
            && let Some(code) = capacity
                .check("PersistentVolumeClaim", serde_json::to_value(claim)?, false)
                .await?
        {
            return Ok(PlacementVerdict::from_capacity(&code));
        }
        let deployment = match self.workload_deployment(
            flash,
            &owner,
            &image,
            storage.rootfs_bytes,
            claim
                .as_ref()
                .filter(|_| !stateless)
                .and_then(|claim| claim.metadata.name.as_deref()),
            None,
        ) {
            Ok(deployment) => deployment,
            Err(_) => {
                return Ok(PlacementVerdict::Blocked {
                    reason: "invalid_deployment",
                });
            }
        };
        let deployment = deployment.spec.context("missing workload template")?;
        let recreate = deployment
            .strategy
            .as_ref()
            .and_then(|strategy| strategy.type_.as_deref())
            == Some("Recreate");
        let mut template = serde_json::to_value(deployment.template)?;
        template["metadata"]["annotations"]["flash.heterocloud.io/image-size-bytes"] =
            json!(image.image_size_bytes.to_string());
        if workload.effective_gpu_count() > 0 {
            let devices = Api::<FlashGpuDevice>::all(client.clone())
                .list(&ListParams::default())
                .await?;
            let now = Utc::now().timestamp();
            let nodes = devices
                .items
                .iter()
                .filter(|device| {
                    device_visible_to(device, flash.spec.subject_id.as_deref().unwrap_or_default())
                        && workload
                            .gpu_type
                            .as_ref()
                            .is_none_or(|requested| requested == &device.spec.gpu_type)
                        && (gpu_device_available(device, now)
                            || device.status.as_ref().is_some_and(|status| {
                                status.health == FlashGpuHealth::Healthy
                                    && status.reservation.as_ref().is_some_and(|reservation| {
                                        reservation.service_instance_id
                                            == flash.spec.service_instance_id
                                            && reservation.lease_expires_at > now
                                    })
                            }))
                })
                .map(|device| &device.spec.node_name)
                .collect::<BTreeSet<_>>();
            if nodes.is_empty() {
                return Ok(PlacementVerdict::Blocked {
                    reason: "gpu_unavailable",
                });
            }
            template["spec"]["affinity"]["nodeAffinity"]["requiredDuringSchedulingIgnoredDuringExecution"] = json!({
                "nodeSelectorTerms": [{"matchExpressions": [{"key":"kubernetes.io/hostname","operator":"In","values":nodes}]}]
            });
        }
        if existing.is_some() && !recreate {
            let deployments = Api::<Deployment>::namespaced(client.clone(), namespace);
            let has_running_revision = deployments
                .get_opt(&name)
                .await?
                .and_then(|deployment| deployment.spec)
                .is_some_and(|spec| spec.replicas.unwrap_or(1) > 0);
            if has_running_revision
                && let Some(code) = capacity.check_replicas(template.clone(), false, 1).await?
            {
                return Ok(PlacementVerdict::from_capacity(&code));
            }
        }
        Ok(
            match capacity
                .check_replicas(template, existing.is_some(), workload.replicas)
                .await?
            {
                Some(code) => PlacementVerdict::from_capacity(&code),
                None => PlacementVerdict::Feasible,
            },
        )
    }
}

#[derive(Clone, Copy, Debug, serde::Serialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum PlacementVerdict {
    Feasible,
    Blocked { reason: &'static str },
    Unavailable { reason: &'static str },
}

impl PlacementVerdict {
    pub fn unavailable() -> Self {
        Self::Unavailable {
            reason: "capacity_metrics_unavailable",
        }
    }

    fn from_capacity(code: &str) -> Self {
        let reason = match code {
            "insufficient_compute_capacity" => "insufficient_compute_capacity",
            "insufficient_pod_capacity" => "insufficient_pod_capacity",
            "insufficient_disk_capacity" => "insufficient_disk_capacity",
            "insufficient_inodes" => "insufficient_inodes",
            "insufficient_replicated_storage" => "insufficient_replicated_storage",
            "insufficient_topology_capacity" => "insufficient_topology_capacity",
            "no_eligible_node" => "no_eligible_node",
            "storage_replica_policy_unavailable" => {
                return Self::Unavailable {
                    reason: "storage_replica_policy_unavailable",
                };
            }
            "image_capacity_unknown" => {
                return Self::Unavailable {
                    reason: "image_capacity_unknown",
                };
            }
            _ => return Self::unavailable(),
        };
        Self::Blocked { reason }
    }
}

#[derive(Clone)]
pub struct ControllerContext {
    services: kube::runtime::reflector::Store<FlashService>,
    client: Client,
    placement: PlacementConfig,
    namespace: String,
    additional_protected_networks: Vec<IpNet>,
    dns_networks: Vec<IpNet>,
    secret_manager_networks: Vec<IpNet>,
    vpc_guard_networks: Vec<IpNet>,
    public_domain: Option<String>,
    activator_namespace: String,
    activator_service: String,
    activator_port: u16,
}

pub struct ControllerConfig {
    pub placement: PlacementConfig,
    pub namespace: String,
    pub additional_protected_networks: Vec<IpNet>,
    pub dns_networks: Vec<IpNet>,
    pub secret_manager_networks: Vec<IpNet>,
    pub vpc_guard_networks: Vec<IpNet>,
    pub public_domain: Option<String>,
    pub activator_namespace: String,
    pub activator_service: String,
    pub activator_port: u16,
}

pub async fn run_controller(client: Client, config: ControllerConfig) -> Result<()> {
    let namespace = config.namespace.clone();
    let services = Api::<FlashService>::namespaced(client.clone(), &namespace);
    let gpu_jobs = Api::<FlashGpuJob>::namespaced(client.clone(), &namespace);
    let deployments = Api::<Deployment>::namespaced(client.clone(), &namespace);
    let network_services = Api::<Service>::namespaced(client.clone(), &namespace);
    let service_accounts = Api::<ServiceAccount>::namespaced(client.clone(), &namespace);
    let network_policies = Api::<NetworkPolicy>::namespaced(client.clone(), &namespace);
    let persistent_volume_claims =
        Api::<PersistentVolumeClaim>::namespaced(client.clone(), &namespace);
    let pods = Api::<Pod>::namespaced(client.clone(), &namespace);
    let autoscalers = Api::<HorizontalPodAutoscaler>::namespaced(client.clone(), &namespace);
    let http_routes = Api::<HTTPRoute>::namespaced(client.clone(), &namespace);
    let security_policies = Api::<SecurityPolicy>::namespaced(client.clone(), &namespace);
    let oidc_secrets = Api::<Secret>::namespaced(client.clone(), &namespace);
    let domains =
        Api::<crate::custom_domains::FlashDomain>::namespaced(client.clone(), &config.namespace);
    let controller = Controller::new(services, watcher::Config::default());
    let context = Arc::new(ControllerContext {
        services: controller.store(),
        client,
        placement: config.placement,
        namespace: config.namespace,
        additional_protected_networks: config.additional_protected_networks,
        dns_networks: config.dns_networks,
        secret_manager_networks: config.secret_manager_networks,
        vpc_guard_networks: config.vpc_guard_networks,
        public_domain: config.public_domain,
        activator_namespace: config.activator_namespace,
        activator_service: config.activator_service,
        activator_port: config.activator_port,
    });

    info!("FlashService controller started");
    let scheduler_client = context.client.clone();
    let scheduler_namespace = namespace.clone();
    let service_controller = async move {
        controller
            .owns(deployments, watcher::Config::default())
            .owns(autoscalers, watcher::Config::default())
            .owns(http_routes, watcher::Config::default())
            .owns(security_policies, watcher::Config::default())
            .owns(domains, watcher::Config::default())
            .owns(
                oidc_secrets,
                watcher::Config::default().labels("flash.heterocloud.io/credential=oidc"),
            )
            .owns(network_services, watcher::Config::default())
            .owns(service_accounts, watcher::Config::default())
            .owns(network_policies, watcher::Config::default())
            .owns(persistent_volume_claims, watcher::Config::default())
            .owns(gpu_jobs, watcher::Config::default())
            .watches(pods, watcher::Config::default(), flash_service_for_pod)
            .run(reconcile, error_policy, context)
            .for_each(|result| async move {
                match result {
                    Ok((object, _action)) => info!(
                        name = %object.name,
                        namespace = %object.namespace.as_deref().unwrap_or(""),
                        "FlashService reconciled"
                    ),
                    Err(error) => error!(error = %error, "FlashService reconciliation failed"),
                }
            })
            .await;
        Ok::<(), anyhow::Error>(())
    };
    tokio::try_join!(
        service_controller,
        run_gpu_scheduler(scheduler_client, scheduler_namespace)
    )?;
    Ok(())
}

struct WeeklyMeter {
    usage: FlashWeeklyUsage,
    gpu_usage: Option<FlashGpuWeeklyUsage>,
    cpu_exhausted: bool,
    memory_exhausted: bool,
    gpu_exhausted: bool,
    gpu_remaining_seconds: u64,
}

#[derive(Default)]
struct WeeklyTotals {
    organization_cpu: u64,
    organization_memory: u64,
    organization_gpu: u64,
    cloud_organization_cpu: u64,
    cloud_organization_memory: u64,
    cloud_organization_gpu: u64,
    member_cpu: u64,
    member_memory: u64,
    member_gpu: u64,
}

fn weekly_totals(
    flash: &FlashService,
    now: i64,
    week_started_at: i64,
    peers: &[FlashService],
    records: &[FlashUsageRecord],
) -> WeeklyTotals {
    let mut totals = WeeklyTotals::default();
    let mut recorded_services = BTreeSet::new();
    let cloud_accounts = flash.spec.policy.cloud_organization.as_ref().map(|cloud| {
        cloud
            .account_ids
            .iter()
            .map(String::as_str)
            .collect::<BTreeSet<_>>()
    });
    let owners: BTreeMap<_, _> = peers
        .iter()
        .map(|peer| {
            (
                peer.spec.service_instance_id.as_str(),
                peer.spec.quota_user_id.as_deref(),
            )
        })
        .collect();
    for record in records {
        if record.spec.usage.week_started_at != week_started_at {
            continue;
        }
        let account_match = record.spec.organization_id == flash.spec.organization_id;
        let cloud_match = cloud_accounts
            .as_ref()
            .is_some_and(|accounts| accounts.contains(record.spec.organization_id.as_str()));
        if !account_match && !cloud_match {
            continue;
        }
        recorded_services.insert(record.spec.service_instance_id.as_str());
        if cloud_match {
            totals.cloud_organization_cpu = totals
                .cloud_organization_cpu
                .saturating_add(record.spec.usage.cpu_millicore_seconds);
            totals.cloud_organization_memory = totals
                .cloud_organization_memory
                .saturating_add(record.spec.usage.memory_mib_seconds);
            totals.cloud_organization_gpu = totals
                .cloud_organization_gpu
                .saturating_add(record.spec.usage.gpu_seconds);
        }
        if !account_match {
            continue;
        }
        totals.organization_cpu = totals
            .organization_cpu
            .saturating_add(record.spec.usage.cpu_millicore_seconds);
        totals.organization_memory = totals
            .organization_memory
            .saturating_add(record.spec.usage.memory_mib_seconds);
        totals.organization_gpu = totals
            .organization_gpu
            .saturating_add(record.spec.usage.gpu_seconds);
        let owner = record.spec.quota_user_id.as_deref().or_else(|| {
            owners
                .get(record.spec.service_instance_id.as_str())
                .copied()
                .flatten()
        });
        if flash
            .spec
            .quota_user_id
            .as_deref()
            .is_some_and(|user| owner == Some(user))
        {
            totals.member_cpu = totals
                .member_cpu
                .saturating_add(record.spec.usage.cpu_millicore_seconds);
            totals.member_memory = totals
                .member_memory
                .saturating_add(record.spec.usage.memory_mib_seconds);
            totals.member_gpu = totals
                .member_gpu
                .saturating_add(record.spec.usage.gpu_seconds);
        }
    }
    // Legacy peers without a durable record must be counted once during a
    // rolling upgrade; records for deleted services remain chargeable.
    for peer in peers {
        if recorded_services.contains(peer.spec.service_instance_id.as_str()) {
            continue;
        }
        let account_match = peer.spec.organization_id == flash.spec.organization_id;
        let cloud_match = cloud_accounts
            .as_ref()
            .is_some_and(|accounts| accounts.contains(peer.spec.organization_id.as_str()));
        if !account_match && !cloud_match {
            continue;
        }
        let usage = projected_weekly_usage(peer, now);
        if cloud_match {
            totals.cloud_organization_cpu = totals
                .cloud_organization_cpu
                .saturating_add(usage.cpu_millicore_seconds);
            totals.cloud_organization_memory = totals
                .cloud_organization_memory
                .saturating_add(usage.memory_mib_seconds);
            totals.cloud_organization_gpu = totals
                .cloud_organization_gpu
                .saturating_add(usage.gpu_seconds);
        }
        if !account_match {
            continue;
        }
        totals.organization_cpu = totals
            .organization_cpu
            .saturating_add(usage.cpu_millicore_seconds);
        totals.organization_memory = totals
            .organization_memory
            .saturating_add(usage.memory_mib_seconds);
        totals.organization_gpu = totals.organization_gpu.saturating_add(usage.gpu_seconds);
        if flash.spec.quota_user_id.is_some() && peer.spec.quota_user_id == flash.spec.quota_user_id
        {
            totals.member_cpu = totals
                .member_cpu
                .saturating_add(usage.cpu_millicore_seconds);
            totals.member_memory = totals
                .member_memory
                .saturating_add(usage.memory_mib_seconds);
            totals.member_gpu = totals.member_gpu.saturating_add(usage.gpu_seconds);
        }
    }
    totals
}

#[must_use]
pub fn utc_week_start(timestamp: i64) -> i64 {
    const WEEK_SECONDS: i64 = 7 * 24 * 60 * 60;
    const FIRST_MONDAY_AFTER_UNIX_EPOCH: i64 = 4 * 24 * 60 * 60;
    (timestamp - FIRST_MONDAY_AFTER_UNIX_EPOCH).div_euclid(WEEK_SECONDS) * WEEK_SECONDS
        + FIRST_MONDAY_AFTER_UNIX_EPOCH
}

/// Returns this service's up-to-date allocation meter without changing the
/// resource. The controller persists the projection every reconciliation and
/// the read-only usage API uses the same calculation between reconciliations.
#[must_use]
pub fn projected_weekly_usage(flash: &FlashService, now: i64) -> FlashWeeklyUsage {
    let week_started_at = utc_week_start(now);
    let status = flash.status.as_ref();
    let previous = status
        .and_then(|status| status.weekly_usage.as_ref())
        .filter(|usage| usage.week_started_at == week_started_at);
    let legacy_gpu = status
        .and_then(|status| status.gpu_weekly_usage.as_ref())
        .filter(|usage| usage.week_started_at == week_started_at);
    let last_metered_at = previous
        .map(|usage| usage.last_metered_at)
        .or_else(|| legacy_gpu.map(|usage| usage.last_metered_at))
        .unwrap_or(now)
        .max(week_started_at)
        .min(now);
    let ready_replicas = status.map_or(0, |status| {
        u64::try_from(status.ready_replicas.max(0)).unwrap_or_default()
    });
    let elapsed = u64::try_from(now.saturating_sub(last_metered_at)).unwrap_or_default();
    let cpu = status
        .and_then(|s| s.allocated_cpu_millis)
        .unwrap_or_else(|| {
            ready_replicas.saturating_mul(u64::from(flash.spec.workload.cpu_millis))
        });
    let memory = status
        .and_then(|s| s.allocated_memory_mib)
        .unwrap_or_else(|| {
            ready_replicas.saturating_mul(u64::from(flash.spec.workload.memory_mib))
        });
    let gpu = status
        .and_then(|s| s.allocated_gpu_count)
        .unwrap_or_else(|| {
            ready_replicas.saturating_mul(u64::from(flash.spec.workload.effective_gpu_count()))
        });
    FlashWeeklyUsage {
        week_started_at,
        cpu_millicore_seconds: previous
            .map_or(0, |usage| usage.cpu_millicore_seconds)
            .saturating_add(elapsed.saturating_mul(cpu)),
        memory_mib_seconds: previous
            .map_or(0, |usage| usage.memory_mib_seconds)
            .saturating_add(elapsed.saturating_mul(memory)),
        gpu_seconds: previous
            .map(|usage| usage.gpu_seconds)
            .or_else(|| legacy_gpu.map(|usage| usage.used_seconds))
            .unwrap_or_default()
            .saturating_add(elapsed.saturating_mul(gpu)),
        last_metered_at: now,
        max_cpu_millicore_seconds: flash.spec.policy.max_weekly_cpu_millicore_seconds,
        max_memory_mib_seconds: flash.spec.policy.max_weekly_memory_mib_seconds,
        max_gpu_seconds: flash.spec.policy.max_weekly_gpu_seconds,
    }
}

async fn meter_weekly_usage(
    services: &Api<FlashService>,
    usage_records: &Api<FlashUsageRecord>,
    flash: &FlashService,
    now: i64,
) -> Result<WeeklyMeter, ReconcileError> {
    let mut usage = projected_weekly_usage(flash, now);
    let record_name = flash.name_any();
    if let Some(record) = usage_records.get_opt(&record_name).await? {
        if record.spec.service_instance_id != flash.spec.service_instance_id
            || record.spec.organization_id != flash.spec.organization_id
        {
            return Err(ReconcileError::Resource(anyhow::anyhow!(
                "usage record identity does not match FlashService"
            )));
        }
        if record.spec.usage.week_started_at == usage.week_started_at {
            usage.cpu_millicore_seconds = usage
                .cpu_millicore_seconds
                .max(record.spec.usage.cpu_millicore_seconds);
            usage.memory_mib_seconds = usage
                .memory_mib_seconds
                .max(record.spec.usage.memory_mib_seconds);
            usage.gpu_seconds = usage.gpu_seconds.max(record.spec.usage.gpu_seconds);
        }
    }
    usage.last_metered_at = now;
    let desired_record = FlashUsageRecord::new(
        &record_name,
        FlashUsageRecordSpec {
            service_instance_id: flash.spec.service_instance_id.clone(),
            organization_id: flash.spec.organization_id.clone(),
            project_id: flash.spec.project_id.clone(),
            quota_user_id: flash.spec.quota_user_id.clone(),
            display_name: flash.spec.display_name.clone(),
            cpu_millis: flash.spec.workload.cpu_millis,
            memory_mib: flash.spec.workload.memory_mib,
            gpu_count: flash.spec.workload.effective_gpu_count(),
            usage: usage.clone(),
        },
    );
    usage_records
        .patch(
            &record_name,
            &PatchParams::apply(FIELD_MANAGER).force(),
            &Patch::Apply(&desired_record),
        )
        .await?;

    let peers = services.list(&ListParams::default()).await?.items;
    let records = usage_records.list(&ListParams::default()).await?.items;
    let totals = weekly_totals(flash, now, usage.week_started_at, &peers, &records);
    let gpu_limit = flash.spec.policy.max_weekly_gpu_seconds;
    let member = flash.spec.policy.member.as_ref();
    let cloud = flash.spec.policy.cloud_organization.as_ref();
    let member_gpu_remaining = member.map_or(u64::MAX, |limit| {
        limit
            .max_weekly_gpu_seconds
            .saturating_sub(totals.member_gpu)
    });
    Ok(WeeklyMeter {
        gpu_usage: (flash.spec.workload.effective_gpu_count() > 0).then_some(FlashGpuWeeklyUsage {
            week_started_at: usage.week_started_at,
            used_seconds: usage.gpu_seconds,
            last_metered_at: now,
            limit_seconds: gpu_limit,
        }),
        cpu_exhausted: totals.organization_cpu
            >= flash.spec.policy.max_weekly_cpu_millicore_seconds
            || cloud.is_some_and(|limit| {
                totals.cloud_organization_cpu >= limit.max_weekly_cpu_millicore_seconds
            })
            || member
                .is_some_and(|limit| totals.member_cpu >= limit.max_weekly_cpu_millicore_seconds),
        memory_exhausted: totals.organization_memory
            >= flash.spec.policy.max_weekly_memory_mib_seconds
            || cloud.is_some_and(|limit| {
                totals.cloud_organization_memory >= limit.max_weekly_memory_mib_seconds
            })
            || member
                .is_some_and(|limit| totals.member_memory >= limit.max_weekly_memory_mib_seconds),
        gpu_exhausted: (flash.spec.workload.effective_gpu_count() > 0
            || flash
                .status
                .as_ref()
                .and_then(|s| s.allocated_gpu_count)
                .unwrap_or_default()
                > 0)
            && (totals.organization_gpu >= gpu_limit
                || cloud.is_some_and(|limit| {
                    totals.cloud_organization_gpu >= limit.max_weekly_gpu_seconds
                })
                || member.is_some_and(|limit| totals.member_gpu >= limit.max_weekly_gpu_seconds)),
        gpu_remaining_seconds: gpu_limit
            .saturating_sub(totals.organization_gpu)
            .min(cloud.map_or(u64::MAX, |limit| {
                limit
                    .max_weekly_gpu_seconds
                    .saturating_sub(totals.cloud_organization_gpu)
            }))
            .min(member_gpu_remaining),
        usage,
    })
}

fn apply_weekly_meter(status: &mut FlashServiceStatus, meter: &WeeklyMeter) {
    status.weekly_usage = Some(meter.usage.clone());
    status.cpu_quota_exhausted = meter.cpu_exhausted;
    status.memory_quota_exhausted = meter.memory_exhausted;
    status.gpu_weekly_usage = meter.gpu_usage.clone();
    status.gpu_quota_exhausted = meter.gpu_exhausted;
}

fn exhausted_quota_message(meter: &WeeklyMeter) -> Option<String> {
    let mut resources = Vec::new();
    if meter.cpu_exhausted {
        resources.push("CPU");
    }
    if meter.memory_exhausted {
        resources.push("memory");
    }
    if meter.gpu_exhausted {
        resources.push("GPU");
    }
    (!resources.is_empty()).then(|| {
        format!(
            "weekly {} runtime limit reached; service resumes at the next UTC week or after the owner raises the limit",
            resources.join(", ")
        )
    })
}

struct GpuJobState {
    phase: FlashGpuJobPhase,
    assignment: Option<FlashGpuAssignment>,
}

async fn reconcile_gpu_job(
    client: &Client,
    namespace: &str,
    flash: &FlashService,
    owner: &OwnerReference,
    now: i64,
    quota_remaining_seconds: u64,
    suspended: bool,
) -> Result<Option<GpuJobState>, ReconcileError> {
    let jobs = Api::<FlashGpuJob>::namespaced(client.clone(), namespace);
    let name = flash.name_any();
    if flash.spec.workload.effective_gpu_count() == 0 || suspended {
        match jobs.delete(&name, &DeleteParams::default()).await {
            Ok(_) => {}
            Err(kube::Error::Api(response)) if response.code == 404 => {}
            Err(error) => return Err(error.into()),
        }
        return Ok(None);
    }
    let existing = jobs.get_opt(&name).await?;
    let unchanged_request = existing.as_ref().is_some_and(|job| {
        job.spec.service_instance_id == flash.spec.service_instance_id
            && job.spec.organization_id == flash.spec.organization_id
            && job.spec.project_id == flash.spec.project_id
            && job
                .metadata
                .owner_references
                .as_ref()
                .is_some_and(|owners| owners.iter().any(|o| o.uid == owner.uid))
            && job.spec.gpu_type == flash.spec.workload.gpu_type
            && job.spec.subject_id == flash.spec.subject_id.as_deref().unwrap_or_default()
    });
    let queued_at = existing
        .as_ref()
        .filter(|_| unchanged_request)
        .map_or(now, |job| job.spec.queued_at);
    let mut desired = FlashGpuJob::new(
        &name,
        FlashGpuJobSpec {
            service_instance_id: flash.spec.service_instance_id.clone(),
            service_generation: flash.spec.desired_generation,
            subject_id: flash.spec.subject_id.clone().unwrap_or_default(),
            organization_id: flash.spec.organization_id.clone(),
            project_id: flash.spec.project_id.clone(),
            gpu_type: flash.spec.workload.gpu_type.clone(),
            count: 1,
            quota_remaining_seconds,
            queued_at,
        },
    );
    desired.metadata.owner_references = Some(vec![owner.clone()]);
    let applied = jobs
        .patch(
            &name,
            &PatchParams::apply(FIELD_MANAGER).force(),
            &Patch::Apply(&desired),
        )
        .await?;
    // A generation-only update may keep its existing GPU reservation; the
    // image/capacity checks must run before a working GPU service is stopped.
    // A server-side apply keeps old status when a GPU type or owner changes.
    // Do not let those stale assignments reach a Deployment;
    // the scheduler must validate it against the new request first.
    Ok(Some(gpu_job_state(&applied, unchanged_request)))
}

fn gpu_job_state(job: &FlashGpuJob, status_is_current: bool) -> GpuJobState {
    let status = status_is_current.then_some(job.status.as_ref()).flatten();
    GpuJobState {
        phase: status.map_or(FlashGpuJobPhase::Queued, |status| status.phase),
        assignment: status.and_then(|status| {
            matches!(
                status.phase,
                FlashGpuJobPhase::Reserved | FlashGpuJobPhase::Running
            )
            .then(|| status.assignment.clone())
            .flatten()
        }),
    }
}

fn gpu_scheduling_status(
    flash: &FlashService,
    state: Option<&GpuJobState>,
) -> Option<FlashGpuSchedulingStatus> {
    state.map(|state| FlashGpuSchedulingStatus {
        phase: state.phase,
        gpu_type: flash.spec.workload.gpu_type.clone(),
        display_name: state
            .assignment
            .as_ref()
            .map(|assignment| assignment.model.clone()),
    })
}

fn is_scale_to_zero(flash: &FlashService) -> bool {
    flash
        .spec
        .workload
        .autoscaling
        .as_ref()
        .is_some_and(|scaling| scaling.min_replicas == 0)
}

fn activity_timestamp(flash: &FlashService) -> Option<i64> {
    flash
        .metadata
        .annotations
        .as_ref()?
        .get(LAST_ACTIVITY_ANNOTATION)?
        .parse()
        .ok()
}

fn should_scale_to_zero(flash: &FlashService, now: i64) -> bool {
    let Some(scaling) = flash
        .spec
        .workload
        .autoscaling
        .as_ref()
        .filter(|scaling| scaling.min_replicas == 0)
    else {
        return false;
    };
    let was_ready = flash.status.as_ref().is_some_and(|status| {
        status.phase == FlashServicePhase::Ready
            && (status.observed_generation == flash.spec.desired_generation
                // An update to an already sleeping service stays asleep. A real
                // request refreshes the activity annotation and wakes it normally.
                || (status.cold && status.desired_replicas == 0))
    });
    was_ready
        && activity_timestamp(flash)
            .is_some_and(|last| now.saturating_sub(last) >= i64::from(scaling.idle_timeout_seconds))
}

async fn mark_activity(
    services: &Api<FlashService>,
    flash: &FlashService,
    timestamp: i64,
) -> Result<(), ReconcileError> {
    services
        .patch(
            &flash.name_any(),
            &PatchParams::apply(FIELD_MANAGER),
            &Patch::Merge(json!({
                "metadata": {"annotations": {(LAST_ACTIVITY_ANNOTATION): timestamp.to_string()}}
            })),
        )
        .await?;
    Ok(())
}

async fn reconcile(
    flash: Arc<FlashService>,
    context: Arc<ControllerContext>,
) -> Result<Action, ReconcileError> {
    let name = flash.name_any();
    let runtime_class = workload_runtime_class(flash.spec.workload.effective_gpu_count());
    let services = Api::<FlashService>::namespaced(context.client.clone(), &context.namespace);
    let allocation = observe_allocation(&context, &flash).await?;
    let usage_records =
        Api::<FlashUsageRecord>::namespaced(context.client.clone(), &context.namespace);

    let owner = flash
        .controller_owner_ref(&())
        .ok_or(ReconcileError::MissingOwnerReference)?;
    let hostname = public_hostname(&flash, context.public_domain.as_deref())?;
    let desired_route = desired_http_route(
        &flash,
        &owner,
        hostname.as_deref(),
        &context.activator_namespace,
        &context.activator_service,
        context.activator_port,
    )?;
    if let Err(error) = crate::custom_domains::reconcile_routes(
        context.client.clone(),
        &context.namespace,
        &flash,
        &owner,
        desired_route.as_ref(),
    )
    .await
    {
        tracing::warn!(service = %name, error = %error, "custom domain route reconciliation failed");
    }
    let authentication = lb_auth::prepare(
        context.client.clone(),
        &context.namespace,
        &flash,
        &owner,
        hostname.as_deref(),
        desired_route.as_ref(),
    )
    .await?;

    // Stopping must remain possible even when image inspection or VPC setup is
    // failing. Keep the Deployment template, PVC, endpoints and credentials;
    // only remove the HPA and drain replicas before releasing the GPU lease.
    if flash.spec.workload.restore_from_backup_id.is_some() {
        let storage_class = context
            .placement
            .persistent_storage_class
            .as_deref()
            .ok_or(ReconcileError::PersistentStorageUnavailable)?;
        if !crate::backups::ensure_restored_home(
            context.client.clone(),
            &context.namespace,
            &flash,
            storage_class,
        )
        .await?
        {
            let status = FlashServiceStatus {
                phase: FlashServicePhase::Provisioning,
                observed_generation: flash.spec.desired_generation,
                runtime_class: runtime_class.into(),
                message: Some(
                    "restoring backup into a new persistent disk; workload remains stopped".into(),
                ),
                ..FlashServiceStatus::default()
            };
            patch_observed_status(&services, &allocation, &flash, status).await?;
            return Ok(Action::requeue(Duration::from_secs(3)));
        }
    }
    if flash.spec.workload.stopped {
        let now = Utc::now().timestamp();
        let meter = meter_weekly_usage(&services, &usage_records, &flash, now).await?;
        suspend_deployment(&context.client, &context.namespace, &name).await?;
        let pods = Api::<Pod>::namespaced(context.client.clone(), &context.namespace)
            .list(&ListParams::default().labels(&format!(
                "flash.heterocloud.io/instance={}",
                flash.spec.service_instance_id
            )))
            .await?;
        let mut gpu_released = flash.spec.workload.effective_gpu_count() == 0;
        if !pods.items.iter().any(pod_is_active) && flash.spec.workload.effective_gpu_count() > 0 {
            let jobs = Api::<FlashGpuJob>::namespaced(context.client.clone(), &context.namespace);
            if let Some(job) = jobs.get_opt(&name).await? {
                if job.metadata.deletion_timestamp.is_none() {
                    match jobs.delete(&name, &DeleteParams::default()).await {
                        Ok(_) => {}
                        Err(kube::Error::Api(response)) if response.code == 404 => {}
                        Err(error) => return Err(error.into()),
                    }
                }
                gpu_released = false;
            } else {
                gpu_released = true;
            }
        }
        let mut status = explicit_stop_status(&flash, &pods.items, gpu_released);
        status.oidc_callback_url = hostname
            .as_ref()
            .filter(|_| flash.spec.workload.exposure.endpoint_mode == EndpointMode::Web)
            .map(|hostname| format!("https://{hostname}{}", lb_auth::CALLBACK_PATH));
        apply_weekly_meter(&mut status, &meter);
        let complete = status.stopped;
        patch_observed_status(&services, &allocation, &flash, status).await?;
        return Ok(Action::requeue(Duration::from_secs(if complete {
            30
        } else {
            2
        })));
    }

    if let Err(error) = flash
        .spec
        .workload
        .validate()
        .map_err(ReconcileError::from)
        .and_then(|()| public_hostname(&flash, context.public_domain.as_deref()).map(|_| ()))
    {
        if flash.spec.workload.effective_gpu_count() > 0 {
            suspend_deployment(&context.client, &context.namespace, &name).await?;
            let gpu_jobs =
                Api::<FlashGpuJob>::namespaced(context.client.clone(), &context.namespace);
            match gpu_jobs.delete(&name, &DeleteParams::default()).await {
                Ok(_) => {}
                Err(kube::Error::Api(response)) if response.code == 404 => {}
                Err(delete_error) => return Err(delete_error.into()),
            }
        }
        patch_observed_status(
            &services,
            &allocation,
            &flash,
            FlashServiceStatus {
                phase: FlashServicePhase::Error,
                observed_generation: flash.spec.desired_generation,
                desired_replicas: i32::try_from(flash.spec.workload.replicas).unwrap_or(i32::MAX),
                runtime_class: runtime_class.into(),
                message: Some(error.to_string()),
                ..FlashServiceStatus::default()
            },
        )
        .await?;
        return Ok(Action::requeue(Duration::from_secs(30)));
    }

    if flash.spec.workload.network.is_some()
        && flash
            .annotations()
            .get("vpc.heterocloud.io/applied-generation")
            != Some(&flash.spec.desired_generation.to_string())
    {
        patch_observed_status(
            &services,
            &allocation,
            &flash,
            FlashServiceStatus {
                phase: FlashServicePhase::Provisioning,
                observed_generation: flash.spec.desired_generation,
                desired_replicas: i32::try_from(flash.spec.workload.replicas).unwrap_or(i32::MAX),
                runtime_class: runtime_class.into(),
                message: Some("waiting for VPC policies and private DNS".into()),
                ..Default::default()
            },
        )
        .await?;
        return Ok(Action::requeue(Duration::from_secs(2)));
    }
    let now = Utc::now().timestamp();
    let weekly_meter = meter_weekly_usage(&services, &usage_records, &flash, now).await?;
    let cold = should_scale_to_zero(&flash, now);
    let quota_message = exhausted_quota_message(&weekly_meter);
    let suspended = cold || quota_message.is_some();
    // Quota enforcement must remain effective even when replacement image
    // inspection fails and the previous revision is still running.
    if quota_message.is_some() {
        suspend_deployment(&context.client, &context.namespace, &name).await?;
    }
    let gpu_job_state = reconcile_gpu_job(
        &context.client,
        &context.namespace,
        &flash,
        &owner,
        now,
        weekly_meter.gpu_remaining_seconds,
        suspended,
    )
    .await?;
    let gpu_assignment = gpu_job_state
        .as_ref()
        .and_then(|state| state.assignment.as_ref());

    let desired_replicas = i32::try_from(flash.spec.workload.replicas)
        .map_err(|_| ReconcileError::InvalidReplicaCount)?;
    if flash.spec.workload.effective_gpu_count() > 0 && !suspended && gpu_assignment.is_none() {
        suspend_deployment(&context.client, &context.namespace, &name).await?;
        let mut status = FlashServiceStatus {
            phase: FlashServicePhase::Provisioning,
            observed_generation: flash.spec.desired_generation,
            desired_replicas,
            runtime_class: runtime_class.into(),
            gpu_scheduling: gpu_scheduling_status(&flash, gpu_job_state.as_ref()),
            message: Some("queued for a visible healthy GPU of the requested type".into()),
            ..FlashServiceStatus::default()
        };
        apply_weekly_meter(&mut status, &weekly_meter);
        patch_observed_status(&services, &allocation, &flash, status).await?;
        return Ok(Action::requeue(Duration::from_secs(5)));
    }
    let disk_budget_bytes = u64::from(flash.spec.workload.ephemeral_storage_gib)
        .checked_mul(GIB_BYTES)
        .ok_or(ReconcileError::StorageBudgetOverflow)?;
    let peer_cache = verified_peer_image_inspection(&services, &flash, disk_budget_bytes).await?;
    let inspection = if let Some(inspection) = cached_image_inspection(&flash, disk_budget_bytes) {
        inspection
    } else {
        match (
            tokio::time::timeout(
                Duration::from_secs(30),
                context
                    .placement
                    .image_inspector
                    .inspect(&flash.spec.workload.image, disk_budget_bytes),
            )
            .await,
            peer_cache,
        ) {
            (Ok(Ok(inspection)), _) => inspection,
            (Ok(Err(error)), Some(cached)) if error.allows_verified_cache() => {
                warn!(name = %name, "registry unavailable; using same-organization digest-verified image metadata");
                cached
            }
            (Ok(Err(error)), _) if error.retryable() => {
                let mut status = FlashServiceStatus {
                    phase: FlashServicePhase::Provisioning,
                    observed_generation: flash.spec.desired_generation,
                    desired_replicas,
                    runtime_class: runtime_class.into(),
                    message: Some(format!("waiting for image inspection: {error}")),
                    ..FlashServiceStatus::default()
                };
                apply_weekly_meter(&mut status, &weekly_meter);
                patch_observed_status(&services, &allocation, &flash, status).await?;
                return Ok(Action::requeue(Duration::from_secs(30)));
            }
            (Ok(Err(error)), _) => {
                // An invalid replacement image must never stop the last healthy revision.
                let mut status = FlashServiceStatus {
                    phase: FlashServicePhase::Error,
                    observed_generation: flash.spec.desired_generation,
                    desired_replicas,
                    runtime_class: runtime_class.into(),
                    message: Some(error.to_string()),
                    ..FlashServiceStatus::default()
                };
                apply_weekly_meter(&mut status, &weekly_meter);
                patch_observed_status(&services, &allocation, &flash, status).await?;
                return Ok(Action::await_change());
            }
            (Err(_), Some(cached)) => cached,
            (Err(_), None) => {
                let mut status = FlashServiceStatus {
                    phase: FlashServicePhase::Provisioning,
                    observed_generation: flash.spec.desired_generation,
                    desired_replicas,
                    runtime_class: runtime_class.into(),
                    message: Some(
                        "waiting for image inspection: OCI registry request timed out".into(),
                    ),
                    ..FlashServiceStatus::default()
                };
                apply_weekly_meter(&mut status, &weekly_meter);
                patch_observed_status(&services, &allocation, &flash, status).await?;
                return Ok(Action::requeue(Duration::from_secs(30)));
            }
        }
    };

    let persistent_volume_claims =
        Api::<PersistentVolumeClaim>::namespaced(context.client.clone(), &context.namespace);
    let existing_claim = if context.placement.persistent_storage_class.is_some() {
        persistent_volume_claims
            .get_opt(&format!("{name}-home"))
            .await?
    } else {
        None
    };
    let existing_storage = existing_claim.as_ref().map(claim_storage).transpose()?;
    let stateless = flash
        .spec
        .workload
        .deployment
        .as_ref()
        .is_some_and(|p| p.stateless);
    let allocate_home = context.placement.persistent_storage_class.is_some()
        && (!stateless || existing_claim.is_some());
    let storage = match storage_allocation_retaining(
        inspection.writable_storage_bytes,
        allocate_home,
        flash.spec.workload.rootfs_storage_gib,
        flash.spec.workload.persistent_storage_gib,
        existing_storage
            .map(|(requested, _)| requested)
            .unwrap_or(0),
    ) {
        Ok(storage) => storage,
        Err(error) => {
            // An invalid update must leave the last working Deployment and PVC intact.
            let mut status = FlashServiceStatus {
                phase: FlashServicePhase::Error,
                observed_generation: flash.spec.desired_generation,
                desired_replicas,
                runtime_class: runtime_class.into(),
                message: Some(error.to_string()),
                // A retained ReplicaSet can still need to recreate a Pod while
                // this revision's storage update is invalid. Keep the verified
                // image identity/budget available to admission in that case.
                resolved_image: Some(inspection.resolved_image.clone()),
                image_size_bytes: Some(inspection.image_size_bytes),
                ..FlashServiceStatus::default()
            };
            apply_weekly_meter(&mut status, &weekly_meter);
            patch_observed_status(&services, &allocation, &flash, status).await?;
            return Ok(Action::requeue(Duration::from_secs(30)));
        }
    };
    let persistent_volume_claim = context
        .placement
        .persistent_storage_class
        .as_deref()
        .filter(|_| allocate_home)
        .map(|storage_class| {
            desired_persistent_volume_claim(&flash, &owner, storage_class, storage.persistent_bytes)
        })
        .transpose()?;
    let mut deployment = context.placement.workload_deployment(
        &flash,
        &owner,
        &inspection,
        storage.rootfs_bytes,
        persistent_volume_claim
            .as_ref()
            .filter(|_| !stateless)
            .and_then(|claim| claim.metadata.name.as_deref()),
        gpu_assignment,
    )?;
    let deployments = Api::<Deployment>::namespaced(context.client.clone(), &context.namespace);
    let current_deployment = deployments.get_opt(&name).await?;
    let template_generation = flash.spec.desired_generation.to_string();
    let current_generation = current_deployment
        .as_ref()
        .and_then(deployment_pod_generation);
    let new_template =
        current_deployment.is_none() || current_generation.as_deref() != Some(&template_generation);
    if new_template {
        if let Some(metadata) = deployment
            .spec
            .as_mut()
            .and_then(|s| s.template.metadata.as_mut())
        {
            metadata.annotations.get_or_insert_default().insert(
                "flash.heterocloud.io/image-size-bytes".into(),
                inspection.image_size_bytes.to_string(),
            );
        }
    } else if let Some(current) = &current_deployment {
        preserve_legacy_probe_fields(current, &mut deployment);
    }
    if let Some(capacity) = &context.placement.capacity {
        let mut shortage = None;
        if let Some(claim) = &persistent_volume_claim
            && claim_needs_storage_update(existing_storage, storage.persistent_bytes)
        {
            shortage = capacity
                .check(
                    "PersistentVolumeClaim",
                    serde_json::to_value(claim).map_err(anyhow::Error::from)?,
                    false,
                )
                .await
                .unwrap_or_else(|_| Some("capacity_metrics_unavailable".into()));
        }
        if shortage.is_none() && new_template && !suspended {
            let template = deployment
                .spec
                .as_ref()
                .ok_or_else(|| anyhow::anyhow!("missing template"))?
                .template
                .clone();
            shortage = capacity
                .check(
                    "Pod",
                    serde_json::to_value(template).map_err(anyhow::Error::from)?,
                    deployment
                        .spec
                        .as_ref()
                        .and_then(|s| s.strategy.as_ref())
                        .and_then(|s| s.type_.as_deref())
                        == Some("Recreate"),
                )
                .await
                .unwrap_or_else(|_| Some("capacity_metrics_unavailable".into()));
        }
        if let Some(code) = shortage {
            let mut status = flash.status.clone().unwrap_or_default();
            status.phase = FlashServicePhase::Provisioning;
            status.observed_generation = flash.spec.desired_generation;
            status.desired_replicas = desired_replicas;
            status.runtime_class = runtime_class.into();
            status.message = Some(format!(
                "waiting for capacity: {code}; existing revision and disk are retained"
            ));
            status.diagnostics = vec![crate::diagnostics::reason(&code)];
            apply_weekly_meter(&mut status, &weekly_meter);
            patch_observed_status(&services, &allocation, &flash, status).await?;
            return Ok(Action::requeue(Duration::from_secs(15)));
        }
    }
    let desired_network_service =
        desired_service_with_hostname(&flash, &owner, hostname.as_deref())?;
    let http_routes = Api::<HTTPRoute>::namespaced(context.client.clone(), &context.namespace);
    if desired_route.is_none() && !delete_http_route(&http_routes, &name).await? {
        return Ok(Action::requeue(Duration::from_secs(2)));
    }
    let network_services = Api::<Service>::namespaced(context.client.clone(), &context.namespace);
    let network_policies =
        Api::<NetworkPolicy>::namespaced(context.client.clone(), &context.namespace);
    let service_accounts =
        Api::<ServiceAccount>::namespaced(context.client.clone(), &context.namespace);
    let params = PatchParams::apply(FIELD_MANAGER).force();
    let current_network_service = network_services.get_opt(&name).await?;
    let forwarded_ingress_networks = if flash.spec.workload.exposure.kind == ExposureType::Public
        && flash.spec.workload.exposure.traffic_mode == TrafficMode::Forwarded
        && flash.spec.workload.exposure.endpoint_mode != EndpointMode::Web
    {
        assigned_forwarder_networks(&context.client, current_network_service.as_ref()).await?
    } else {
        Vec::new()
    };
    // Reuse the namespaced controller cache. Ready services reconcile at least every 30s.
    let peer_services = if flash.spec.workload.public_peers.is_some() {
        context.services.state()
    } else {
        Vec::new()
    };
    let network_policy = desired_network_policy_with_networks(
        &flash,
        &owner,
        NetworkPolicyOptions {
            additional_protected_networks: &context.additional_protected_networks,
            dns_networks: &context.dns_networks,
            secret_manager_networks: &context.secret_manager_networks,
            vpc_guard_networks: &context.vpc_guard_networks,
            forwarded_ingress_networks: &forwarded_ingress_networks,
            activator_namespace: &context.activator_namespace,
            peer_services: &peer_services,
            allow_activator: is_scale_to_zero(&flash),
        },
    )?;

    if let Some(persistent_volume_claim) = &persistent_volume_claim
        && claim_needs_storage_update(existing_storage, storage.persistent_bytes)
    {
        persistent_volume_claims
            .patch(
                &persistent_volume_claim.name_any(),
                &params,
                &Patch::Apply(persistent_volume_claim),
            )
            .await?;
    }
    let secret_account_name = flash_secret_service_account_name(&flash)?;
    if flash.spec.workload.secret_env.is_empty()
        && flash.spec.workload.secret_files.is_empty()
        && flash.spec.workload.task_role.is_none()
    {
        match service_accounts
            .delete(&secret_account_name, &DeleteParams::default())
            .await
        {
            Ok(_) => {}
            Err(kube::Error::Api(response)) if response.code == 404 => {}
            Err(error) => return Err(error.into()),
        }
    } else {
        let account = desired_secret_service_account(&flash, &owner)?;
        service_accounts
            .patch(&secret_account_name, &params, &Patch::Apply(&account))
            .await?;
    }
    network_policies
        .patch(&name, &params, &Patch::Apply(&network_policy))
        .await?;
    let applied_deployment = reconcile_scaling(
        &context.client,
        &context.namespace,
        &flash,
        &owner,
        deployment,
        suspended,
    )
    .await?;
    let desired_replicas = applied_deployment
        .spec
        .as_ref()
        .and_then(|spec| spec.replicas)
        .unwrap_or(desired_replicas);
    let network_service = if let Some(network_service) = &desired_network_service {
        Some(
            network_services
                .patch(&name, &params, &Patch::Apply(network_service))
                .await?,
        )
    } else {
        match network_services
            .delete(&name, &DeleteParams::default())
            .await
        {
            Ok(_) => {}
            Err(kube::Error::Api(response)) if response.code == 404 => {}
            Err(error) => return Err(error.into()),
        }
        None
    };
    let http_route = if let Some(route) = desired_route {
        let route = if authentication.ready {
            route
        } else {
            lb_auth::blocked_route(route)
        };
        Some(
            http_routes
                .patch(&name, &params, &Patch::Apply(&route))
                .await?,
        )
    } else {
        None
    };
    let endpoints = network_service
        .as_ref()
        .map(|service| {
            if flash.spec.workload.exposure.endpoint_mode == EndpointMode::Web {
                if authentication.ready {
                    web_endpoints(&flash, service, http_route.as_ref(), hostname.as_deref())
                } else {
                    Vec::new()
                }
            } else {
                service_endpoints(&flash, service, hostname.as_deref())
            }
        })
        .unwrap_or_default();
    let endpoint_ready = flash.spec.workload.ports.is_empty() || !endpoints.is_empty();
    let pod_generation = deployment_pod_generation(&applied_deployment)
        .unwrap_or_else(|| flash.spec.desired_generation.to_string());
    let pods = Api::<Pod>::namespaced(context.client.clone(), &context.namespace)
        .list(&ListParams::default().labels(&format!(
            "flash.heterocloud.io/instance={},{}={}",
            flash.spec.service_instance_id, GENERATION_LABEL, pod_generation
        )))
        .await?;
    let mut status = FlashServiceStatus {
        observed_generation: flash.spec.desired_generation,
        desired_replicas,
        runtime_class: runtime_class.into(),
        endpoints,
        private_endpoints: private_endpoints(&flash),
        oidc_callback_url: hostname
            .as_ref()
            .filter(|_| flash.spec.workload.exposure.endpoint_mode == EndpointMode::Web)
            .map(|hostname| format!("https://{hostname}{}", lb_auth::CALLBACK_PATH)),
        resolved_image: Some(inspection.resolved_image),
        image_size_bytes: Some(inspection.image_size_bytes),
        writable_storage_bytes: Some(inspection.writable_storage_bytes),
        rootfs_storage_bytes: Some(storage.rootfs_bytes),
        persistent_storage_bytes: persistent_volume_claim
            .as_ref()
            .map(|_| storage.persistent_bytes),
        persistent_storage_capacity_bytes: existing_storage.map(|(_, capacity)| capacity),
        storage_resize_pending: persistent_volume_claim.is_some()
            && persistent_resize_pending(
                existing_claim.as_ref(),
                existing_storage,
                storage.persistent_bytes,
            ),
        image_entrypoint: Some(inspection.image_entrypoint),
        image_cmd: Some(inspection.image_cmd),
        image_architecture: Some(inspection.architecture),
        disk_usage: allocation.disk.clone(),
        cold,
        gpu_scheduling: gpu_scheduling_status(&flash, gpu_job_state.as_ref()),
        ..FlashServiceStatus::default()
    };
    apply_weekly_meter(&mut status, &weekly_meter);
    let action = update_workload_status(
        &mut status,
        &pods.items,
        &applied_deployment,
        endpoint_ready,
        !flash.spec.workload.ports.is_empty(),
    );
    if status.storage_resize_pending && status.phase == FlashServicePhase::Ready {
        status.phase = FlashServicePhase::Provisioning;
        status.message =
            Some("waiting for persistent disk expansion; existing data is retained".into());
    }
    if suspended {
        status.desired_replicas = 0;
        status.ready_replicas = 0;
        status.phase = FlashServicePhase::Ready;
        status.message = quota_message.or_else(|| {
            Some("scaled to zero; the next HTTP request will cold-start one replica".into())
        });
    }
    if hostname.is_some()
        && !status.endpoints.is_empty()
        && status.phase == FlashServicePhase::Ready
    {
        let note = if flash.spec.workload.exposure.endpoint_mode == EndpointMode::Web {
            "HTTPRoute accepted; external DNS, TLS and HTTPS reachability are not verified"
        } else {
            "Load balancer allocated; DNS publication/resolution is not verified"
        };
        status.message = Some(match status.message.take() {
            Some(message) => format!("{message}; {note}"),
            None => note.into(),
        });
    }
    if let Some(message) = authentication.message {
        status.phase = FlashServicePhase::Provisioning;
        status.message = Some(message.into());
    }
    let phase_ready = status.phase == FlashServicePhase::Ready;
    patch_observed_status(&services, &allocation, &flash, status).await?;
    if is_scale_to_zero(&flash) && phase_ready && activity_timestamp(&flash).is_none() {
        mark_activity(&services, &flash, now).await?;
        return Ok(Action::requeue(Duration::from_secs(30)));
    }
    if phase_ready {
        Ok(Action::requeue(Duration::from_secs(30)))
    } else {
        Ok(action)
    }
}

fn explicit_stop_status(
    flash: &FlashService,
    pods: &[Pod],
    gpu_released: bool,
) -> FlashServiceStatus {
    let mut status = flash.status.clone().unwrap_or_default();
    status.observed_generation = flash.spec.desired_generation;
    status.desired_replicas = 0;
    status.ready_replicas =
        i32::try_from(pods.iter().filter(|pod| pod_is_ready(pod)).count()).unwrap_or(i32::MAX);
    status.runtime_class = workload_runtime_class(flash.spec.workload.effective_gpu_count()).into();
    status.cold = false;
    status.stopped = !pods.iter().any(pod_is_active) && gpu_released;
    status.phase = if status.stopped {
        FlashServicePhase::Ready
    } else {
        FlashServicePhase::Provisioning
    };
    if gpu_released {
        status.gpu_scheduling = None;
    }
    status.message = Some(if status.stopped {
        "stopped; persistent home and service settings are retained".into()
    } else {
        "stopping; waiting for workload Pods and GPU reservation to drain".into()
    });
    status
}

fn pod_is_active(pod: &Pod) -> bool {
    !matches!(
        pod.status.as_ref().and_then(|s| s.phase.as_deref()),
        Some("Failed" | "Succeeded")
    )
}

fn preserve_legacy_probe_fields(current: &Deployment, desired: &mut Deployment) {
    let Some(old) = current.spec.as_ref().and_then(|s| s.template.spec.as_ref()) else {
        return;
    };
    let Some(new) = desired.spec.as_mut() else {
        return;
    };
    if let Some(spec) = new.template.spec.as_mut() {
        // A controller upgrade or operator policy change must not recreate an
        // existing user's containers. New service generations use the current
        // placement policy.
        spec.topology_spread_constraints = old.topology_spread_constraints.clone();
        for container in &mut spec.containers {
            if let Some(previous) = old.containers.iter().find(|c| c.name == container.name) {
                container.readiness_probe = previous.readiness_probe.clone();
                container.startup_probe = previous.startup_probe.clone();
                container.liveness_probe = previous.liveness_probe.clone();
                container.lifecycle = previous.lifecycle.clone();
            }
        }
    }
    let key = "flash.heterocloud.io/image-size-bytes";
    if let Some(value) = current
        .spec
        .as_ref()
        .and_then(|s| s.template.metadata.as_ref())
        .and_then(|m| m.annotations.as_ref())
        .and_then(|a| a.get(key))
    {
        new.template
            .metadata
            .get_or_insert_default()
            .annotations
            .get_or_insert_default()
            .insert(key.into(), value.clone());
    }
}

fn update_workload_status(
    status: &mut FlashServiceStatus,
    pods: &[Pod],
    deployment: &Deployment,
    endpoint_ready: bool,
    needs_endpoint: bool,
) -> Action {
    let desired_replicas = status.desired_replicas;
    status.ready_replicas =
        i32::try_from(pods.iter().filter(|pod| pod_is_ready(pod)).count()).unwrap_or(i32::MAX);
    let ready = status.ready_replicas >= desired_replicas
        && endpoint_ready
        && deployment
            .status
            .as_ref()
            .is_none_or(|s| s.available_replicas.unwrap_or(0) >= desired_replicas);
    // ReplicaSets retain failed/evicted Pods. A healthy replacement must not
    // inherit a retired Pod's failure forever, or block a scale-down drain.
    let active = pods
        .iter()
        .filter(|pod| {
            pod.metadata.deletion_timestamp.is_none()
                && !matches!(
                    pod.status.as_ref().and_then(|s| s.phase.as_deref()),
                    Some("Failed" | "Succeeded")
                )
        })
        .cloned()
        .collect::<Vec<_>>();
    let failure = (!ready)
        .then(|| workload_failure_message(if active.is_empty() { pods } else { &active }))
        .flatten()
        .or_else(|| {
            (!ready)
                .then(|| deployment_failure_message(deployment))
                .flatten()
        });
    status.phase = if failure.is_some() {
        FlashServicePhase::Error
    } else if ready {
        FlashServicePhase::Ready
    } else {
        FlashServicePhase::Provisioning
    };
    status.message = failure.or_else(|| {
        if ready {
            workload_restart_message(pods)
        } else if let Some(message) = workload_pending_message(pods) {
            Some(message)
        } else if !needs_endpoint {
            Some(format!(
                "waiting for {desired_replicas} {} replicas",
                status.runtime_class
            ))
        } else {
            Some(format!(
                "waiting for {desired_replicas} {} replicas and a routable service endpoint",
                status.runtime_class
            ))
        }
    });
    status.diagnostics = crate::diagnostics::collect(
        pods,
        ready,
        status.message.as_deref(),
        status.disk_usage.as_ref(),
    );
    if status.phase == FlashServicePhase::Ready {
        Action::await_change()
    } else {
        Action::requeue(Duration::from_secs(5))
    }
}

fn deployment_failure_message(deployment: &Deployment) -> Option<String> {
    let generation = deployment.metadata.generation?;
    let status = deployment.status.as_ref()?;
    if status.observed_generation? < generation {
        return None;
    }
    // FailedCreate can prevent every Pod from existing, so Pod status alone
    // cannot explain an unsuccessful rollout. Prefer its actionable cause.
    let conditions = status.conditions.as_deref().unwrap_or_default();
    let failure = conditions
        .iter()
        .find(|condition| condition.type_ == "ReplicaFailure" && condition.status == "True")
        .or_else(|| {
            conditions.iter().find(|condition| {
                condition.type_ == "Progressing"
                    && condition.status == "False"
                    && condition.reason.as_deref() == Some("ProgressDeadlineExceeded")
            })
        })?;
    Some(format!(
        "deployment {} cannot complete its update ({}): {}",
        deployment.name_any(),
        failure.reason.as_deref().unwrap_or("ReplicaFailure"),
        failure
            .message
            .as_deref()
            .unwrap_or("replica creation failed")
    ))
}

fn error_policy(
    flash: Arc<FlashService>,
    error: &ReconcileError,
    _context: Arc<ControllerContext>,
) -> Action {
    warn!(name = %flash.name_any(), error = %error, "FlashService will be retried");
    Action::requeue(Duration::from_secs(5))
}

fn status_patch(flash: &FlashService, status: &FlashServiceStatus) -> Value {
    let mut patch = json!({"status": status});
    patch["status"]["diagnostics"] = json!(status.diagnostics);
    patch["status"]["disk_usage"] = json!(status.disk_usage);
    patch["status"]["serving_replicas"] = json!(status.serving_replicas);
    patch["status"]["allocated_cpu_millis"] = json!(status.allocated_cpu_millis);
    patch["status"]["allocated_memory_mib"] = json!(status.allocated_memory_mib);
    patch["status"]["allocated_gpu_count"] = json!(status.allocated_gpu_count);
    // Merge patches must explicitly clear fields omitted by status serialization.
    patch["status"]["resolved_image"] = json!(status.resolved_image);
    patch["status"]["image_size_bytes"] = json!(status.image_size_bytes);
    patch["status"]["writable_storage_bytes"] = json!(status.writable_storage_bytes);
    patch["status"]["rootfs_storage_bytes"] = json!(status.rootfs_storage_bytes);
    patch["status"]["persistent_storage_bytes"] = json!(status.persistent_storage_bytes);
    patch["status"]["persistent_storage_capacity_bytes"] =
        json!(status.persistent_storage_capacity_bytes);
    patch["status"]["image_entrypoint"] = json!(status.image_entrypoint);
    patch["status"]["image_cmd"] = json!(status.image_cmd);
    patch["status"]["image_architecture"] = json!(status.image_architecture);
    patch["status"]["gpu_weekly_usage"] = json!(status.gpu_weekly_usage);
    patch["status"]["weekly_usage"] = json!(status.weekly_usage);
    patch["status"]["gpu_scheduling"] = json!(status.gpu_scheduling);
    if let Some(version) = &flash.metadata.resource_version {
        patch["metadata"] = json!({"resourceVersion": version});
    }
    patch
}

struct ObservedAllocation {
    pods: Vec<Pod>,
    serving: u32,
    cpu_millis: u64,
    memory_mib: u64,
    gpu_count: u64,
    disk: Option<crate::diagnostics::DiskUsage>,
}

async fn observe_allocation(
    context: &ControllerContext,
    flash: &FlashService,
) -> Result<ObservedAllocation, ReconcileError> {
    let pods = Api::<Pod>::namespaced(context.client.clone(), &context.namespace)
        .list(&ListParams::default().labels(&format!(
            "flash.heterocloud.io/instance={}",
            flash.spec.service_instance_id
        )))
        .await?
        .items;
    let (cpu, memory, gpu) = running_allocation(&pods)?;
    let serving =
        u32::try_from(pods.iter().filter(|p| pod_is_ready(p)).count()).unwrap_or(u32::MAX);
    let disk = if let Some(capacity) = &context.placement.capacity {
        capacity.disk_usage(&flash.spec.service_instance_id).await
    } else {
        None
    };
    Ok(ObservedAllocation {
        pods,
        serving,
        cpu_millis: cpu,
        memory_mib: memory,
        gpu_count: gpu,
        disk,
    })
}

fn running_allocation(pods: &[Pod]) -> Result<(u64, u64, u64), ReconcileError> {
    let (mut cpu, mut memory, mut gpu) = (0_u64, 0_u64, 0_u64);
    for pod in pods
        .iter()
        .filter(|p| p.status.as_ref().and_then(|s| s.phase.as_deref()) == Some("Running"))
    {
        let Some(container) = pod
            .spec
            .as_ref()
            .and_then(|s| s.containers.iter().find(|c| c.name == "workload"))
        else {
            continue;
        };
        let Some(requests) = container
            .resources
            .as_ref()
            .and_then(|r| r.requests.as_ref())
        else {
            continue;
        };
        if let Some(value) = requests.get("cpu") {
            let millis = if let Some(m) = value.0.strip_suffix('m') {
                m.parse::<u64>()
                    .map_err(|_| ReconcileError::InvalidStorageQuantity)?
            } else {
                value
                    .0
                    .parse::<u64>()
                    .map_err(|_| ReconcileError::InvalidStorageQuantity)?
                    .saturating_mul(1000)
            };
            cpu = cpu.saturating_add(millis);
        }
        if let Some(value) = requests.get("memory") {
            memory = memory.saturating_add(storage_quantity_bytes(&value.0)?.div_ceil(MIB_BYTES));
        }
        if let Some(value) = requests.get(GPU_RESOURCE_NAME) {
            gpu = gpu.saturating_add(
                value
                    .0
                    .parse::<u64>()
                    .map_err(|_| ReconcileError::InvalidStorageQuantity)?,
            );
        }
    }
    Ok((cpu, memory, gpu))
}

async fn patch_observed_status(
    services: &Api<FlashService>,
    allocation: &ObservedAllocation,
    flash: &FlashService,
    mut status: FlashServiceStatus,
) -> Result<(), ReconcileError> {
    status.serving_replicas = Some(allocation.serving);
    status.allocated_cpu_millis = Some(allocation.cpu_millis);
    status.allocated_memory_mib = Some(allocation.memory_mib);
    status.allocated_gpu_count = Some(allocation.gpu_count);
    status.disk_usage = allocation.disk.clone();
    if status.diagnostics.is_empty() {
        status.diagnostics = crate::diagnostics::collect(
            &allocation.pods,
            status.phase == FlashServicePhase::Ready,
            status.message.as_deref(),
            status.disk_usage.as_ref(),
        );
        if status.phase == FlashServicePhase::Error && status.diagnostics.is_empty() {
            status
                .diagnostics
                .push(crate::diagnostics::reason("deployment_failed"));
        }
    }
    patch_status_if_changed(services, flash, status).await
}

async fn patch_status_if_changed(
    services: &Api<FlashService>,
    flash: &FlashService,
    status: FlashServiceStatus,
) -> Result<(), ReconcileError> {
    if flash.status.as_ref() != Some(&status) {
        services
            .patch_status(
                &flash.name_any(),
                &PatchParams::default(),
                &Patch::Merge(status_patch(flash, &status)),
            )
            .await?;
    }
    Ok(())
}

#[derive(Default)]
struct DeploymentOptions<'a> {
    image_entrypoint: &'a [String],
    image_cmd: &'a [String],
    image_architecture: Option<&'a str>,
    helper_image: Option<&'a str>,
    persistent_volume_claim: Option<&'a str>,
    registry_pull_secret: Option<&'a str>,
    admin_volume_mounts: &'a [AdminVolumeMount],
    gpu_assignment: Option<&'a FlashGpuAssignment>,
    workload_identity_endpoint: Option<&'a str>,
    zone_spread: ZoneSpreadMode,
    network_spread: ZoneSpreadMode,
}

fn flash_secret_service_account_name(flash: &FlashService) -> Result<String, ReconcileError> {
    let id = Uuid::parse_str(&flash.spec.service_instance_id)
        .map_err(|_| ReconcileError::InvalidServiceId)?;
    Ok(format!("flash-{}", id.simple()))
}

fn desired_secret_service_account(
    flash: &FlashService,
    owner: &OwnerReference,
) -> Result<ServiceAccount, ReconcileError> {
    from_value(json!({
        "apiVersion": "v1",
        "kind": "ServiceAccount",
        "metadata": {
            "name": flash_secret_service_account_name(flash)?,
            "labels": base_labels(flash),
            "ownerReferences": [owner],
        },
        "automountServiceAccountToken": false,
    }))
}

fn workload_network_probe(
    port: u16,
    path: Option<&str>,
    period_seconds: u16,
    timeout_seconds: u16,
    failure_threshold: u32,
) -> Value {
    let mut probe = match path {
        Some(path) => json!({"httpGet":{"path":path,"port":port,"scheme":"HTTP"}}),
        None => json!({"tcpSocket":{"port":port}}),
    };
    probe["periodSeconds"] = json!(period_seconds);
    probe["timeoutSeconds"] = json!(timeout_seconds);
    probe["failureThreshold"] = json!(failure_threshold);
    probe
}

fn desired_deployment(
    flash: &FlashService,
    owner: &OwnerReference,
    resolved_image: &str,
    rootfs_storage_bytes: u64,
    options: DeploymentOptions<'_>,
) -> Result<Deployment, ReconcileError> {
    let name = flash.name_any();
    let workload = &flash.spec.workload;
    let secret_env = workload.effective_secret_env()?;
    let secret_account_name = flash_secret_service_account_name(flash)?;
    let mut pod_annotations = BTreeMap::new();
    if !secret_env.is_empty() {
        pod_annotations.insert(
            "vault.hashicorp.com/agent-inject".to_owned(),
            "true".to_owned(),
        );
        pod_annotations.insert(
            "vault.hashicorp.com/agent-pre-populate-only".to_owned(),
            "true".to_owned(),
        );
        pod_annotations.insert(
            "vault.hashicorp.com/role".to_owned(),
            "heterosecrets-flash-workload".to_owned(),
        );
        pod_annotations.insert(
            "vault.hashicorp.com/agent-inject-containers".to_owned(),
            "workload".to_owned(),
        );
        for secret_name in secret_env.values().collect::<BTreeSet<_>>() {
            let path = format!("secret/data/flash/{secret_account_name}/{secret_name}");
            pod_annotations.insert(
                format!("vault.hashicorp.com/agent-inject-secret-{secret_name}"),
                path.clone(),
            );
            pod_annotations.insert(
                format!("vault.hashicorp.com/agent-inject-template-{secret_name}"),
                format!(
                    "{{{{- with secret \"{path}\" -}}}}{{{{ .Data.data.value }}}}{{{{- end -}}}}"
                ),
            );
            pod_annotations.insert(
                format!("vault.hashicorp.com/agent-inject-perms-{secret_name}"),
                "0400".to_owned(),
            );
        }
    }
    let mut labels = base_labels(flash);
    labels.insert(
        GENERATION_LABEL.into(),
        flash.spec.desired_generation.to_string(),
    );
    if workload.exposure.traffic_mode == TrafficMode::Direct {
        labels.insert(
            TRAFFIC_MODE_ANNOTATION.into(),
            TrafficMode::Direct.as_annotation().into(),
        );
    }
    let mut seen_ports = BTreeSet::new();
    let ports = workload
        .ports
        .iter()
        .filter(|port| seen_ports.insert((port.container_port, port.protocol)))
        .map(|port| {
            json!({
                "name": port.name,
                "containerPort": port.container_port,
                "protocol": port.protocol.as_kubernetes(),
            })
        })
        .collect::<Vec<_>>();
    let mut env = workload
        .env
        .iter()
        .map(|(name, value)| json!({"name": name, "value": value}))
        .collect::<Vec<_>>();
    if let Some(role) = workload.task_role {
        let endpoint = options.workload_identity_endpoint.ok_or_else(|| {
            anyhow::anyhow!("task_role requires provider workloadIdentity.endpoint")
        })?;
        pod_annotations.insert("iam.heterocloud.io/task-role".into(), role.to_string());
        env.extend([
            json!({"name":"HETEROCLOUD_ENDPOINT","value":endpoint}),
            json!({"name":"HETEROCLOUD_ORGANIZATION_ID","value":flash.spec.organization_id}),
            json!({"name":"HETEROCLOUD_WORKLOAD_TOKEN_FILE","value":"/var/run/secrets/heterocloud-workload/token"}),
        ]);
    }
    let mut container = json!({
        "name": "workload",
        "image": resolved_image,
        "imagePullPolicy": "IfNotPresent",
        "lifecycle": {"preStop":{"sleep":{"seconds":5}}},
        "ports": ports,
        "env": env,
        "resources": {
            "requests": {
                "cpu": format!("{}m", workload.cpu_millis),
                "memory": format!("{}Mi", workload.memory_mib),
                "ephemeral-storage": rootfs_storage_bytes.to_string(),
            },
            "limits": {
                "cpu": format!("{}m", workload.cpu_millis),
                "memory": format!("{}Mi", workload.memory_mib),
                "ephemeral-storage": rootfs_storage_bytes.to_string(),
            }
        },
        "securityContext": {
            "runAsNonRoot": false,
            "runAsUser": 0,
            "runAsGroup": 0,
            "allowPrivilegeEscalation": false,
            "capabilities": {"drop": ["NET_RAW"]},
        }
    });
    let deployment_policy = workload.deployment.clone().unwrap_or_default();
    let readiness_endpoint = deployment_policy
        .health_check
        .as_ref()
        .map(|check| (check.port, check.path.as_deref()))
        .or_else(|| {
            workload
                .ports
                .iter()
                .find(|port| port.protocol == crate::domain::TransportProtocol::Tcp)
                .map(|port| (port.container_port, None))
        });
    if let Some((port, path)) = readiness_endpoint {
        container["readinessProbe"] = workload_network_probe(port, path, 5, 2, 3);
    }

    let liveness_check = deployment_policy.liveness_check.as_ref();
    // A service with no readiness endpoint still needs a startup probe to
    // give the application time to bind its liveness endpoint.
    let startup_endpoint = readiness_endpoint
        .or_else(|| liveness_check.map(|check| (check.port, check.path.as_deref())));
    if let Some((port, path)) = startup_endpoint {
        let failure_threshold = deployment_policy
            .deadline_seconds
            .saturating_sub(30)
            .max(30)
            .div_ceil(5);
        container["startupProbe"] = workload_network_probe(port, path, 5, 2, failure_threshold);
    }
    if let Some(check) = liveness_check {
        container["livenessProbe"] = workload_network_probe(
            check.port,
            check.path.as_deref(),
            check.period_seconds,
            check.timeout_seconds,
            u32::from(check.failure_threshold),
        );
    }
    if workload.effective_gpu_count() > 0 {
        let count = workload.effective_gpu_count().to_string();
        container["resources"]["requests"][GPU_RESOURCE_NAME] = json!(count);
        container["resources"]["limits"][GPU_RESOURCE_NAME] = json!(count);
    }
    if !workload.command.is_empty() {
        container["command"] = json!(workload.command);
    }
    if !workload.args.is_empty() {
        container["args"] = json!(workload.args);
    }
    if !secret_env.is_empty() {
        let mut original_command = if workload.command.is_empty() {
            options.image_entrypoint.to_vec()
        } else {
            workload.command.clone()
        };
        original_command.extend(if workload.args.is_empty() {
            options.image_cmd.to_vec()
        } else {
            workload.args.clone()
        });
        if original_command.first().is_none_or(String::is_empty) {
            return Err(ReconcileError::MissingWorkloadCommand);
        }
        let mut launcher_args = secret_env
            .iter()
            .flat_map(|(env_name, secret_name)| {
                [
                    "--secret-env".to_owned(),
                    format!("{env_name}={secret_name}"),
                ]
            })
            .collect::<Vec<_>>();
        launcher_args.push("--".to_owned());
        launcher_args.extend(original_command);
        container["command"] = json!([format!("{SECRET_HELPER_MOUNT}/launcher")]);
        container["args"] = json!(launcher_args);
    }
    let mut volume_mounts = Vec::new();
    if workload.task_role.is_some() {
        volume_mounts.push(json!({"name":"heterocloud-workload-identity","mountPath":"/var/run/secrets/heterocloud-workload","readOnly":true}));
    }
    if !secret_env.is_empty() {
        volume_mounts.push(json!({
            "name": SECRET_HELPER_VOLUME,
            "mountPath": SECRET_HELPER_MOUNT,
            "readOnly": true,
        }));
    }
    if options.persistent_volume_claim.is_some() {
        volume_mounts.push(json!({
            "name": PERSISTENT_HOME_VOLUME,
            "mountPath": PERSISTENT_HOME_MOUNT_PATH,
        }));
    }
    volume_mounts.extend(options.admin_volume_mounts.iter().map(|mount| {
        json!({
            "name": mount.name,
            "mountPath": mount.mount_path,
            "readOnly": mount.read_only,
        })
    }));
    if !volume_mounts.is_empty() {
        container["volumeMounts"] = Value::Array(volume_mounts);
    }
    let mut pod_spec = json!({
        "runtimeClassName": workload_runtime_class(workload.effective_gpu_count()),
        // Both fields must be explicit: API defaulting can restore an omitted
        // serviceAccountName from the deprecated serviceAccount alias during
        // server-side apply after secret injection is removed.
        "serviceAccountName": "default",
        "serviceAccount": "default",
        "automountServiceAccountToken": false,
        "enableServiceLinks": false,
        "terminationGracePeriodSeconds": 30,
        "securityContext": {
            "runAsNonRoot": false,
            "runAsUser": 0,
            "runAsGroup": 0,
            "seccompProfile": {"type": "RuntimeDefault"}
        },
        "topologySpreadConstraints": [{
            "maxSkew": 1,
            "topologyKey": "kubernetes.io/hostname",
            "whenUnsatisfiable": "ScheduleAnyway",
            "labelSelector": {"matchLabels": {"flash.heterocloud.io/instance": flash.spec.service_instance_id}}
        }],
        "containers": [container]
    });
    let multi_replica = workload.replicas > 1
        || workload
            .autoscaling
            .as_ref()
            .is_some_and(|scaling| scaling.max_replicas > 1);
    // A single persistent home is a ReadWriteOnce volume. Do not claim that
    // its simultaneous users can run in separate zones.
    if multi_replica && options.persistent_volume_claim.is_none() {
        for (topology_key, mode) in [
            ("topology.kubernetes.io/zone", options.zone_spread),
            ("heteronetwork.io/network-domain", options.network_spread),
        ] {
            if mode == ZoneSpreadMode::Disabled {
                continue;
            }
            let mut constraint = json!({
                "maxSkew": 1,
                "topologyKey": topology_key,
                "whenUnsatisfiable": if mode == ZoneSpreadMode::Required {
                    "DoNotSchedule"
                } else {
                    "ScheduleAnyway"
                },
                "nodeAffinityPolicy": "Honor",
                "nodeTaintsPolicy": "Honor",
                "labelSelector": {"matchLabels": {"flash.heterocloud.io/instance": flash.spec.service_instance_id}}
            });
            if mode == ZoneSpreadMode::Required {
                // Without two eligible domains, leave excess replicas pending
                // instead of silently presenting a single site as redundant.
                constraint["minDomains"] = json!(2);
            }
            if let Some(constraints) = pod_spec["topologySpreadConstraints"].as_array_mut() {
                constraints.push(constraint);
            }
        }
    }
    if workload.task_role.is_some() {
        pod_spec["serviceAccountName"] = json!(secret_account_name);
        pod_spec["serviceAccount"] = json!(secret_account_name);
    }
    if !secret_env.is_empty() {
        pod_spec["serviceAccountName"] = json!(secret_account_name);
        pod_spec["serviceAccount"] = json!(secret_account_name);
        pod_spec["automountServiceAccountToken"] = json!(true);
        let helper_image = options
            .helper_image
            .ok_or(ReconcileError::MissingHelperImage)?;
        pod_spec["initContainers"] = json!([{
            "name": SECRET_HELPER_VOLUME,
            "image": helper_image,
            "imagePullPolicy": "IfNotPresent",
            "command": ["/bin/cp", "/usr/local/bin/flash-secret-env-launcher", format!("{SECRET_HELPER_MOUNT}/launcher")],
            "resources": {
                "requests": {"cpu": "10m", "memory": "16Mi"},
                "limits": {"cpu": "100m", "memory": "64Mi"},
            },
            "volumeMounts": [{"name": SECRET_HELPER_VOLUME, "mountPath": SECRET_HELPER_MOUNT}],
            "securityContext": {
                "runAsUser": 0,
                "runAsGroup": 0,
                "allowPrivilegeEscalation": false,
                "readOnlyRootFilesystem": true,
                "capabilities": {"drop": ["ALL"]},
            },
        }]);
        let architecture = options
            .image_architecture
            .ok_or(ReconcileError::MissingImageArchitecture)?;
        pod_spec["nodeSelector"] = json!({"kubernetes.io/arch": architecture});
    }
    if workload.network.is_some() {
        let helper_image = options
            .helper_image
            .ok_or(ReconcileError::MissingHelperImage)?;
        let guard = json!({
            "name": "flash-vpc-ready", "image": helper_image, "imagePullPolicy": "IfNotPresent",
            "command": ["/usr/local/bin/flash-vpc-ready"],
            "env": [
                {"name":"NODE_IP","valueFrom":{"fieldRef":{"fieldPath":"status.hostIP"}}},
                {"name":"POD_UID","valueFrom":{"fieldRef":{"fieldPath":"metadata.uid"}}}
            ],
            "securityContext":{"runAsUser":65532,"runAsGroup":65532,"runAsNonRoot":true,"allowPrivilegeEscalation":false,"readOnlyRootFilesystem":true,"capabilities":{"drop":["ALL"]}},
            "resources":{"requests":{"cpu":"10m","memory":"16Mi"},"limits":{"cpu":"100m","memory":"64Mi"}}
        });
        if let Some(init) = pod_spec["initContainers"].as_array_mut() {
            init.push(guard);
        } else {
            pod_spec["initContainers"] = json!([guard]);
        }
    }
    if workload.effective_gpu_count() > 0 {
        pod_spec["nodeSelector"][GPU_READY_LABEL] = json!("true");
        if let Some(assignment) = options.gpu_assignment {
            pod_spec["affinity"] = json!({
                "nodeAffinity": {
                    "requiredDuringSchedulingIgnoredDuringExecution": {
                        "nodeSelectorTerms": [{"matchExpressions": [
                            {"key": "kubernetes.io/hostname", "operator": "In", "values": [assignment.node_name]},
                            {"key": crate::GPU_TYPE_LABEL, "operator": "In", "values": [assignment.gpu_type]}
                        ]}]
                    }
                }
            });
        }
    }
    if let Some(secret) = options.registry_pull_secret {
        pod_spec["imagePullSecrets"] = json!([{"name": secret}]);
    }
    let mut volumes = Vec::new();
    if !secret_env.is_empty() {
        volumes.push(json!({
            "name": SECRET_HELPER_VOLUME,
            "emptyDir": {"medium": "Memory"},
        }));
    }
    if let Some(claim_name) = options.persistent_volume_claim {
        volumes.push(json!({
            "name": PERSISTENT_HOME_VOLUME,
            "persistentVolumeClaim": {"claimName": claim_name},
        }));
    }
    volumes.extend(options.admin_volume_mounts.iter().map(|mount| {
        json!({
            "name": mount.name,
            "persistentVolumeClaim": {"claimName": mount.claim_name},
        })
    }));
    if workload.task_role.is_some() {
        volumes.push(json!({"name":"heterocloud-workload-identity","projected":{"defaultMode":292,
            "sources":[{"serviceAccountToken":{"audience":"heterocloud-workload","expirationSeconds":3600,"path":"token"}}]}}));
    }
    if !volumes.is_empty() {
        pod_spec["volumes"] = Value::Array(volumes);
    }
    let policy = workload.deployment.clone().unwrap_or_default();
    // A shared writable home must not be mounted by old and new revisions at
    // once. An explicit rolling strategy is only valid for stateless services.
    let stateful = options.persistent_volume_claim.is_some()
        || !options.admin_volume_mounts.is_empty()
        || workload.effective_gpu_count() > 0;
    if stateful && policy.strategy == "rolling" {
        return Err(anyhow::anyhow!("rolling updates require a stateless service; use auto or recreate for persistent disks/GPU").into());
    }
    let strategy = if stateful || policy.strategy == "recreate" {
        json!({"type": "Recreate"})
    } else if workload.effective_gpu_count() > 0 {
        json!({
            "type": "RollingUpdate",
            "rollingUpdate": {"maxUnavailable": 1, "maxSurge": 0}
        })
    } else {
        json!({
            "type": "RollingUpdate",
            "rollingUpdate": {"maxUnavailable": 0, "maxSurge": 1}
        })
    };
    let mut template_metadata = json!({"labels": labels});
    if !pod_annotations.is_empty() {
        template_metadata["annotations"] = json!(pod_annotations);
    }
    from_value(json!({
        "apiVersion": "apps/v1",
        "kind": "Deployment",
        "metadata": {
            "name": name,
            "labels": base_labels(flash),
            "ownerReferences": [owner],
        },
        "spec": {
            "replicas": workload.replicas,
            "strategy": strategy,
            "progressDeadlineSeconds": policy.deadline_seconds,
            "minReadySeconds": 5,
            "revisionHistoryLimit": 10,
            "selector": {"matchLabels": {"flash.heterocloud.io/instance": flash.spec.service_instance_id}},
            "template": {
                "metadata": template_metadata,
                "spec": pod_spec
            }
        }
    }))
}

#[derive(Clone, Copy, Debug, PartialEq)]
struct StorageAllocation {
    rootfs_bytes: u64,
    persistent_bytes: u64,
}

fn storage_allocation(
    writable_storage_bytes: u64,
    persistent: bool,
    requested_rootfs_gib: Option<u32>,
    requested_persistent_gib: Option<u32>,
) -> Result<StorageAllocation, ReconcileError> {
    let requested_rootfs_bytes = requested_rootfs_gib
        .map(|gib| {
            u64::from(gib)
                .checked_mul(GIB_BYTES)
                .ok_or(ReconcileError::StorageBudgetOverflow)
        })
        .transpose()?;
    let requested_persistent_bytes = requested_persistent_gib
        .map(|gib| {
            u64::from(gib)
                .checked_mul(GIB_BYTES)
                .ok_or(ReconcileError::StorageBudgetOverflow)
        })
        .transpose()?;
    if !persistent {
        if requested_persistent_bytes.is_some() {
            return Err(ReconcileError::PersistentStorageUnavailable);
        }
        let rootfs_bytes = requested_rootfs_bytes.unwrap_or(writable_storage_bytes);
        if rootfs_bytes > writable_storage_bytes {
            return Err(ReconcileError::InsufficientWritableStorage);
        }
        return Ok(StorageAllocation {
            rootfs_bytes,
            persistent_bytes: 0,
        });
    }
    let minimum = MIN_ROOTFS_STORAGE_BYTES
        .checked_add(MIN_PERSISTENT_STORAGE_BYTES)
        .ok_or(ReconcileError::StorageBudgetOverflow)?;
    if writable_storage_bytes < minimum {
        return Err(ReconcileError::InsufficientWritableStorage);
    }
    let rootfs_bytes =
        requested_rootfs_bytes.unwrap_or_else(|| {
            (writable_storage_bytes / 10)
                .clamp(MIN_ROOTFS_STORAGE_BYTES, MAX_ROOTFS_STORAGE_BYTES)
                .min(writable_storage_bytes.saturating_sub(
                    requested_persistent_bytes.unwrap_or(MIN_PERSISTENT_STORAGE_BYTES),
                ))
        });
    let persistent_bytes =
        requested_persistent_bytes.unwrap_or(writable_storage_bytes.saturating_sub(rootfs_bytes));
    if rootfs_bytes < MIN_ROOTFS_STORAGE_BYTES
        || persistent_bytes < MIN_PERSISTENT_STORAGE_BYTES
        || rootfs_bytes
            .checked_add(persistent_bytes)
            .is_none_or(|bytes| bytes > writable_storage_bytes)
    {
        return Err(ReconcileError::InsufficientWritableStorage);
    }
    Ok(StorageAllocation {
        rootfs_bytes,
        persistent_bytes,
    })
}

fn storage_allocation_retaining(
    writable_storage_bytes: u64,
    persistent: bool,
    requested_rootfs_gib: Option<u32>,
    requested_persistent_gib: Option<u32>,
    existing_requested_bytes: u64,
) -> Result<StorageAllocation, ReconcileError> {
    let mut allocation = storage_allocation(
        writable_storage_bytes,
        persistent,
        requested_rootfs_gib,
        requested_persistent_gib,
    )?;
    if persistent
        && requested_persistent_gib.is_none()
        && allocation.persistent_bytes > existing_requested_bytes
    {
        // CSI rounds requests up to MiB. Round new automatic allocations down
        // before reserving them so its rounded request cannot exceed the same
        // combined budget on the following reconciliation. Existing homes are
        // never shrunk and unchanged rootfs limits remain unchanged.
        allocation.persistent_bytes =
            (allocation.persistent_bytes / MIB_BYTES * MIB_BYTES).max(existing_requested_bytes);
    }
    if persistent && allocation.persistent_bytes < existing_requested_bytes {
        if requested_persistent_gib.is_some() {
            return Err(ReconcileError::PersistentStorageCannotShrink);
        }
        let available_rootfs = writable_storage_bytes.checked_sub(existing_requested_bytes);
        if requested_rootfs_gib.is_some()
            || available_rootfs.is_none_or(|bytes| bytes < MIN_ROOTFS_STORAGE_BYTES)
        {
            return Err(ReconcileError::PersistentStorageExceedsBudget);
        }
        allocation.persistent_bytes = existing_requested_bytes;
        allocation.rootfs_bytes = writable_storage_bytes - existing_requested_bytes;
    }
    Ok(allocation)
}

fn claim_storage(claim: &PersistentVolumeClaim) -> Result<(u64, u64), ReconcileError> {
    let requested = claim
        .spec
        .as_ref()
        .and_then(|spec| spec.resources.as_ref())
        .and_then(|resources| resources.requests.as_ref())
        .and_then(|requests| requests.get("storage"))
        .ok_or(ReconcileError::InvalidStorageQuantity)?;
    let capacity = claim
        .status
        .as_ref()
        .and_then(|status| status.capacity.as_ref())
        .and_then(|capacity| capacity.get("storage"))
        .map(|quantity| storage_quantity_bytes(&quantity.0))
        .transpose()?
        .unwrap_or(0);
    Ok((storage_quantity_bytes(&requested.0)?, capacity))
}

fn claim_needs_storage_update(existing: Option<(u64, u64)>, desired: u64) -> bool {
    // CSI may round capacity above the request. Reapplying a smaller request than
    // that capacity is rejected even when we only intended to update the image.
    existing.is_none_or(|(requested, capacity)| desired > requested.max(capacity))
}

fn persistent_resize_pending(
    claim: Option<&PersistentVolumeClaim>,
    existing: Option<(u64, u64)>,
    desired: u64,
) -> bool {
    existing.is_none_or(|(_, capacity)| capacity < desired)
        || claim
            .and_then(|claim| claim.status.as_ref())
            .and_then(|status| status.conditions.as_ref())
            .is_some_and(|conditions| {
                conditions.iter().any(|condition| {
                    condition.status == "True"
                        && matches!(
                            condition.type_.as_str(),
                            "Resizing" | "FileSystemResizePending"
                        )
                })
            })
}

fn storage_quantity_bytes(value: &str) -> Result<u64, ReconcileError> {
    // Kubernetes quantities are fixed point. Round fractional bytes up, without
    // floating-point precision loss or treating an unrecognized capacity as zero.
    let invalid = || ReconcileError::InvalidStorageQuantity;
    let value = value.strip_prefix('+').unwrap_or(value);
    let boundary = value
        .find(|c: char| !c.is_ascii_digit() && c != '.')
        .unwrap_or(value.len());
    let (number, suffix) = value.split_at(boundary);
    let (whole, fraction) = number.split_once('.').unwrap_or((number, ""));
    if whole.is_empty() && fraction.is_empty()
        || !whole
            .bytes()
            .chain(fraction.bytes())
            .all(|c| c.is_ascii_digit())
    {
        return Err(invalid());
    }
    let mantissa = format!("{whole}{fraction}")
        .parse::<u128>()
        .map_err(|_| invalid())?;
    let mut numerator = mantissa;
    let mut denominator = 10_u128
        .checked_pow(u32::try_from(fraction.len()).map_err(|_| invalid())?)
        .ok_or_else(invalid)?;
    let exponent = match suffix {
        "Ki" | "Mi" | "Gi" | "Ti" | "Pi" | "Ei" => {
            let power = match suffix {
                "Ki" => 1,
                "Mi" => 2,
                "Gi" => 3,
                "Ti" => 4,
                "Pi" => 5,
                _ => 6,
            };
            numerator = numerator
                .checked_mul(1024_u128.pow(power))
                .ok_or_else(invalid)?;
            0
        }
        "n" => -9,
        "u" => -6,
        "m" => -3,
        "" => 0,
        "k" => 3,
        "M" => 6,
        "G" => 9,
        "T" => 12,
        "P" => 15,
        "E" => 18,
        _ => suffix
            .strip_prefix(['e', 'E'])
            .ok_or_else(invalid)?
            .parse::<i32>()
            .map_err(|_| invalid())?,
    };
    if exponent < 0 {
        denominator = denominator
            .checked_mul(
                10_u128
                    .checked_pow(exponent.unsigned_abs())
                    .ok_or_else(invalid)?,
            )
            .ok_or_else(invalid)?;
    } else {
        numerator = numerator
            .checked_mul(
                10_u128
                    .checked_pow(exponent.cast_unsigned())
                    .ok_or_else(invalid)?,
            )
            .ok_or_else(invalid)?;
    }
    let bytes = numerator.div_ceil(denominator);
    if bytes > i64::MAX as u128 {
        return Err(invalid());
    }
    u64::try_from(bytes).map_err(|_| invalid())
}

fn desired_persistent_volume_claim(
    flash: &FlashService,
    owner: &OwnerReference,
    storage_class: &str,
    storage_bytes: u64,
) -> Result<PersistentVolumeClaim, ReconcileError> {
    let mut desired = json!({
        "apiVersion": "v1",
        "kind": "PersistentVolumeClaim",
        "metadata": {
            "name": format!("{}-home", flash.name_any()),
            "labels": base_labels(flash),
            "ownerReferences": [owner],
        },
        "spec": {
            "accessModes": ["ReadWriteMany"],
            "storageClassName": storage_class,
            "volumeMode": "Filesystem",
            "resources": {
                "requests": {"storage": storage_bytes.to_string()},
            },
        },
    });
    if let Some(id) = flash.spec.workload.restore_from_backup_id {
        desired["spec"]["dataSource"] = json!({"apiGroup":"snapshot.storage.k8s.io","kind":"VolumeSnapshot","name":crate::backups::backup_name(id)});
    }
    from_value(desired)
}

// A digest identifies immutable content. Reuse only metadata previously read
// by the provider for the same organization and repository, never mutable tags
// or metadata from another tenant. Recalculate the destination disk allowance.
fn verified_image_from_peer(
    flash: &FlashService,
    peer: &FlashService,
    disk_budget_bytes: u64,
) -> Option<ImageInspection> {
    if flash.spec.organization_id != peer.spec.organization_id {
        return None;
    }
    let requested = oci_client::Reference::try_from(flash.spec.workload.image.clone()).ok()?;
    let digest = requested.digest()?;
    if !digest.strip_prefix("sha256:").is_some_and(|value| {
        value.len() == 64
            && value
                .bytes()
                .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
    }) {
        return None;
    }
    let peer_request = oci_client::Reference::try_from(peer.spec.workload.image.clone()).ok()?;
    if requested.to_string() != peer_request.to_string() {
        return None;
    }
    let status = peer.status.as_ref()?;
    let resolved_image = status.resolved_image.clone()?;
    let resolved = oci_client::Reference::try_from(resolved_image.clone()).ok()?;
    if requested.to_string() != resolved.to_string() {
        return None;
    }
    let image_size_bytes = status.image_size_bytes?;
    let writable_storage_bytes = disk_budget_bytes.checked_sub(image_size_bytes)?;
    if image_size_bytes == 0 || writable_storage_bytes == 0 {
        return None;
    }
    Some(ImageInspection {
        resolved_image,
        image_size_bytes,
        writable_storage_bytes,
        image_entrypoint: status.image_entrypoint.clone()?,
        image_cmd: status.image_cmd.clone()?,
        architecture: status.image_architecture.clone()?,
    })
}

async fn verified_peer_image_inspection(
    services: &Api<FlashService>,
    flash: &FlashService,
    disk_budget_bytes: u64,
) -> Result<Option<ImageInspection>, kube::Error> {
    // Healthy revisions already have their own cache; avoid listing on their
    // normal reconciliation path and on mutable image references.
    if cached_image_inspection(flash, disk_budget_bytes).is_some()
        || !flash.spec.workload.image.contains("@sha256:")
    {
        return Ok(None);
    }
    // Older FlashService objects have no tenant labels. Verify the authoritative
    // organization ID in each spec rather than excluding those recovery sources.
    let peers = services.list(&ListParams::default()).await?;
    Ok(peers
        .items
        .iter()
        .find_map(|peer| verified_image_from_peer(flash, peer, disk_budget_bytes)))
}

fn cached_image_inspection(
    flash: &FlashService,
    disk_budget_bytes: u64,
) -> Option<ImageInspection> {
    let status = flash.status.as_ref()?;
    if status.observed_generation != flash.spec.desired_generation {
        return None;
    }
    let resolved_image = status.resolved_image.clone()?;
    let image_size_bytes = status.image_size_bytes?;
    let writable_storage_bytes = status.writable_storage_bytes?;
    let image_entrypoint = status.image_entrypoint.clone()?;
    let image_cmd = status.image_cmd.clone()?;
    let architecture = status.image_architecture.clone()?;
    let expected_writable = disk_budget_bytes.checked_sub(image_size_bytes)?;
    if image_size_bytes >= disk_budget_bytes || writable_storage_bytes != expected_writable {
        return None;
    }
    Some(ImageInspection {
        resolved_image,
        image_size_bytes,
        writable_storage_bytes,
        image_entrypoint,
        image_cmd,
        architecture,
    })
}

async fn suspend_deployment(
    client: &Client,
    namespace: &str,
    name: &str,
) -> Result<(), ReconcileError> {
    let autoscalers = Api::<HorizontalPodAutoscaler>::namespaced(client.clone(), namespace);
    if !delete_autoscaler(&autoscalers, name).await? {
        return Err(anyhow::anyhow!("waiting for autoscaler deletion before suspension").into());
    }
    let deployments = Api::<Deployment>::namespaced(client.clone(), namespace);
    if deployments.get_opt(name).await?.is_some_and(|deployment| {
        deployment.spec.as_ref().and_then(|spec| spec.replicas) != Some(0)
    }) {
        deployments
            .patch(
                name,
                &PatchParams::default(),
                &Patch::Merge(json!({"spec": {"replicas": 0}})),
            )
            .await?;
    }
    Ok(())
}

pub fn validate_public_domain(domain: &str) -> Result<()> {
    if !valid_dns_subdomain(domain, 214) || domain.parse::<std::net::IpAddr>().is_ok() {
        anyhow::bail!(
            "publicDomain must be a lowercase DNS suffix, without scheme, port, wildcard or trailing dot (maximum 214 characters)"
        );
    }
    Ok(())
}

fn public_hostname(
    flash: &FlashService,
    domain: Option<&str>,
) -> Result<Option<String>, ReconcileError> {
    if flash.spec.workload.exposure.endpoint_mode == EndpointMode::Ip {
        return Ok(None);
    }
    let domain =
        domain.ok_or_else(|| anyhow::anyhow!("domain endpoints require provider publicDomain"))?;
    validate_public_domain(domain)?;
    let id = Uuid::parse_str(&flash.spec.service_instance_id)
        .context("invalid service instance UUID")?;
    Ok(Some(format!("f-{id}.{domain}")))
}

fn desired_autoscaler(
    flash: &FlashService,
    owner: &OwnerReference,
    suspended: bool,
) -> Result<Option<HorizontalPodAutoscaler>, ReconcileError> {
    if suspended {
        return Ok(None);
    }
    let Some(scaling) = &flash.spec.workload.autoscaling else {
        return Ok(None);
    };
    let metrics = [("cpu", scaling.target_cpu_utilization_percent), ("memory", scaling.target_memory_utilization_percent)]
        .into_iter().filter_map(|(name, target)| target.map(|target| json!({
            "type": "Resource", "resource": {"name": name, "target": {"type": "Utilization", "averageUtilization": target}}
        }))).collect::<Vec<_>>();
    Ok(Some(from_value(json!({
        "apiVersion": "autoscaling/v2", "kind": "HorizontalPodAutoscaler",
        "metadata": {"name": flash.name_any(), "labels": base_labels(flash), "ownerReferences": [owner]},
        "spec": {
            "scaleTargetRef": {"apiVersion": "apps/v1", "kind": "Deployment", "name": flash.name_any()},
            "minReplicas": scaling.min_replicas.max(1), "maxReplicas": scaling.max_replicas,
            "metrics": metrics, "behavior": {"scaleDown": {"stabilizationWindowSeconds": 300}}
        }
    }))?))
}

async fn delete_autoscaler(
    api: &Api<HorizontalPodAutoscaler>,
    name: &str,
) -> Result<bool, ReconcileError> {
    if let Some(hpa) = api.get_opt(name).await? {
        if hpa.metadata.deletion_timestamp.is_none() {
            let params = DeleteParams {
                preconditions: Some(kube::api::Preconditions {
                    uid: hpa.metadata.uid,
                    resource_version: hpa.metadata.resource_version,
                }),
                ..DeleteParams::default()
            };
            match api.delete(name, &params).await {
                Ok(_) => {}
                Err(kube::Error::Api(response)) if response.code == 404 => {}
                Err(error) => return Err(error.into()),
            }
        }
        return Ok(api.get_opt(name).await?.is_none());
    }
    Ok(true)
}

fn legacy_owns_replicas(deployment: &Deployment) -> bool {
    deployment
        .metadata
        .managed_fields
        .iter()
        .flatten()
        .any(|entry| {
            entry.manager.as_deref() == Some(FIELD_MANAGER)
                && entry
                    .fields_v1
                    .as_ref()
                    .is_some_and(|fields| fields.0.pointer("/f:spec/f:replicas").is_some())
        })
}

fn merge_field_sets(target: &mut Value, source: &Value) {
    if let (Value::Object(target), Value::Object(source)) = (target, source) {
        for (key, value) in source {
            if let Some(existing) = target.get_mut(key) {
                merge_field_sets(existing, value);
            } else {
                target.insert(key.clone(), value.clone());
            }
        }
    }
}

fn migrated_deployment_fields(deployment: &Deployment) -> Option<Vec<ManagedFieldsEntry>> {
    let fields = deployment.metadata.managed_fields.as_ref()?;
    let is_legacy = |entry: &ManagedFieldsEntry| {
        entry.manager.as_deref() == Some(FIELD_MANAGER)
            && entry.operation.as_deref() == Some("Update")
            && entry.api_version.as_deref() == Some("apps/v1")
            && entry.subresource.as_deref().unwrap_or_default().is_empty()
            && entry.fields_type.as_deref() == Some("FieldsV1")
            && entry
                .fields_v1
                .as_ref()
                .is_some_and(|fields| fields.0.is_object())
    };
    if !fields.iter().any(is_legacy) {
        return None;
    }
    let mut migrated: Vec<ManagedFieldsEntry> = fields
        .iter()
        .filter(|entry| !is_legacy(entry))
        .cloned()
        .collect();
    // Older releases used POST for initialization. Its Update ownership is
    // separate from Apply ownership, even with the same manager name, and keeps
    // omitted annotations, init containers and mounts alive. Transfer only our
    // original ownership; preserve every other manager and subresource.
    for legacy in fields.iter().filter(|entry| is_legacy(entry)) {
        if let Some(applied) = migrated.iter_mut().find(|entry| {
            entry.manager == legacy.manager
                && entry.operation.as_deref() == Some("Apply")
                && entry.api_version == legacy.api_version
                && entry.subresource.as_deref().unwrap_or_default().is_empty()
        }) {
            if let (Some(target), Some(source)) = (&mut applied.fields_v1, &legacy.fields_v1) {
                merge_field_sets(&mut target.0, &source.0);
            } else if applied.fields_v1.is_none() {
                applied.fields_v1 = legacy.fields_v1.clone();
                applied.fields_type = legacy.fields_type.clone();
            }
        } else {
            let mut applied = legacy.clone();
            applied.operation = Some("Apply".into());
            migrated.push(applied);
        }
    }
    Some(migrated)
}

async fn reconcile_scaling(
    client: &Client,
    namespace: &str,
    flash: &FlashService,
    owner: &OwnerReference,
    mut desired: Deployment,
    suspended: bool,
) -> Result<Deployment, ReconcileError> {
    let name = flash.name_any();
    let deployments = Api::<Deployment>::namespaced(client.clone(), namespace);
    let autoscalers = Api::<HorizontalPodAutoscaler>::namespaced(client.clone(), namespace);
    let hpa = desired_autoscaler(flash, owner, suspended)?;
    if hpa.is_none() && !delete_autoscaler(&autoscalers, &name).await? {
        return Err(anyhow::anyhow!("waiting for autoscaler deletion before fixed scaling").into());
    }
    let params = PatchParams::apply(FIELD_MANAGER).force();
    let mut current = match deployments.get_opt(&name).await? {
        Some(current) => current,
        // Initialize once at the requested count, then relinquish main-manager ownership.
        None => {
            deployments
                .patch(&name, &params, &Patch::Apply(&desired))
                .await?
        }
    };
    // Kubernetes leaves an HPA inactive when the target is explicitly at zero.
    // Seed replicas when resuming an autoscaled service before handing off.
    let wake_autoscaler = hpa.is_some()
        && !suspended
        && current.spec.as_ref().and_then(|spec| spec.replicas) == Some(0);
    if hpa.is_none() || legacy_owns_replicas(&current) || wake_autoscaler {
        let replicas = if suspended {
            0
        } else if hpa.is_none() || wake_autoscaler {
            i32::try_from(flash.spec.workload.replicas)
                .map_err(|_| ReconcileError::InvalidReplicaCount)?
        } else {
            current
                .spec
                .as_ref()
                .and_then(|spec| spec.replicas)
                .unwrap_or(1)
        };
        // Share the live count before omission so SSA cannot default it to one.
        // The resourceVersion fences concurrent HPA writes; this manager stays dormant under HPA.
        current = deployments.patch(&name, &PatchParams::apply(REPLICAS_MANAGER).force(), &Patch::Apply(json!({
            "apiVersion": "apps/v1", "kind": "Deployment",
            "metadata": {"name": name, "resourceVersion": current.metadata.resource_version},
            "spec": {"replicas": replicas}
        }))).await?;
    }
    if let Some(fields) = migrated_deployment_fields(&current) {
        // Fence the one-time ownership migration against HPA and other writers.
        // This changes metadata only; the following apply removes stale fields.
        current = deployments
            .patch(
                &name,
                &PatchParams::default(),
                &Patch::Merge(json!({"metadata": {
                    "resourceVersion": current.metadata.resource_version,
                    "managedFields": fields,
                }})),
            )
            .await?;
    }
    if let Some(spec) = desired.spec.as_mut() {
        spec.replicas = None;
    }
    desired.metadata.resource_version = current.metadata.resource_version.clone();
    preserve_unchanged_pod_generation(&deployments, &current, &mut desired).await?;
    let applied = deployments
        .patch(&name, &params, &Patch::Apply(&desired))
        .await?;
    if let Some(hpa) = hpa {
        autoscalers
            .patch(&name, &params, &Patch::Apply(&hpa))
            .await?;
    }
    Ok(applied)
}

fn deployment_pod_generation(deployment: &Deployment) -> Option<String> {
    deployment
        .spec
        .as_ref()?
        .template
        .metadata
        .as_ref()?
        .labels
        .as_ref()?
        .get(GENERATION_LABEL)
        .cloned()
}

async fn preserve_unchanged_pod_generation(
    deployments: &Api<Deployment>,
    current: &Deployment,
    desired: &mut Deployment,
) -> Result<(), ReconcileError> {
    let Some(requested_generation) = deployment_pod_generation(desired) else {
        return Ok(());
    };
    if let Some(current_generation) = deployment_pod_generation(current)
        && current_generation != requested_generation
    {
        let mut candidate = desired.clone();
        if let Some(metadata) = candidate
            .spec
            .as_mut()
            .and_then(|spec| spec.template.metadata.as_mut())
        {
            metadata
                .labels
                .get_or_insert_default()
                .insert(GENERATION_LABEL.into(), current_generation);
        }
        let already_checked = current
            .metadata
            .annotations
            .as_ref()
            .and_then(|annotations| annotations.get(TEMPLATE_OBSERVED_GENERATION))
            == Some(&requested_generation);
        let unchanged = if already_checked {
            true
        } else {
            // Let API defaulting/admission normalize the candidate without creating Pods or writes.
            // Comparing raw templates locally mistakes absent API defaults for workload changes.
            let preview = deployments
                .patch(
                    &desired.name_any(),
                    &PatchParams {
                        dry_run: true,
                        ..PatchParams::apply(FIELD_MANAGER).force()
                    },
                    &Patch::Apply(&candidate),
                )
                .await?;
            preview.spec.as_ref().map(|spec| &spec.template)
                == current.spec.as_ref().map(|spec| &spec.template)
        };
        if unchanged {
            *desired = candidate;
        }
    }
    desired
        .metadata
        .annotations
        .get_or_insert_default()
        .insert(TEMPLATE_OBSERVED_GENERATION.into(), requested_generation);
    Ok(())
}

fn desired_http_route(
    flash: &FlashService,
    owner: &OwnerReference,
    hostname: Option<&str>,
    activator_namespace: &str,
    activator_service: &str,
    activator_port: u16,
) -> Result<Option<HTTPRoute>, ReconcileError> {
    if flash.spec.workload.exposure.endpoint_mode != EndpointMode::Web {
        return Ok(None);
    }
    flash.spec.workload.validate()?;
    let hostname = hostname.ok_or_else(|| anyhow::anyhow!("web requires provider publicDomain"))?;
    let port = &flash.spec.workload.ports[0];
    let backend = if is_scale_to_zero(flash) {
        json!({
            "group": "", "kind": "Service", "name": activator_service,
            "namespace": activator_namespace, "port": activator_port
        })
    } else {
        json!({"group": "", "kind": "Service", "name": flash.name_any(), "port": port.service_port})
    };
    Ok(Some(from_value(json!({
        "apiVersion": "gateway.networking.k8s.io/v1", "kind": "HTTPRoute",
        "metadata": {"name": flash.name_any(), "labels": base_labels(flash), "ownerReferences": [owner]},
        "spec": {
            "parentRefs": [{"group": "gateway.networking.k8s.io", "kind": "Gateway", "name": GATEWAY_NAME, "namespace": GATEWAY_NAMESPACE, "sectionName": GATEWAY_SECTION}],
            "hostnames": [hostname],
            "rules": [{
                "backendRefs": [backend],
                "filters": [{
                    "type": "RequestHeaderModifier",
                    "requestHeaderModifier": {"set": [
                        {"name": "X-Forwarded-Proto", "value": "https"},
                        {"name": "X-Forwarded-Port", "value": "443"}
                    ]}
                }]
            }]
        }
    }))?))
}

async fn delete_http_route(routes: &Api<HTTPRoute>, name: &str) -> Result<bool, ReconcileError> {
    if let Some(route) = routes.get_opt(name).await? {
        if route.metadata.deletion_timestamp.is_none() {
            let params = DeleteParams {
                preconditions: Some(kube::api::Preconditions {
                    uid: route.metadata.uid,
                    resource_version: route.metadata.resource_version,
                }),
                ..DeleteParams::default()
            };
            match routes.delete(name, &params).await {
                Ok(_) => {}
                Err(kube::Error::Api(response)) if response.code == 404 => {}
                Err(error) => return Err(error.into()),
            }
        }
        return Ok(routes.get_opt(name).await?.is_none());
    }
    Ok(true)
}

fn web_endpoints(
    flash: &FlashService,
    service: &Service,
    route: Option<&HTTPRoute>,
    hostname: Option<&str>,
) -> Vec<FlashEndpoint> {
    if !route.is_some_and(route_is_ready)
        || !service
            .spec
            .as_ref()
            .and_then(|spec| spec.cluster_ip.as_deref())
            .is_some_and(|ip| !ip.is_empty() && ip != "None")
    {
        return Vec::new();
    }
    let Some(hostname) = hostname else {
        return Vec::new();
    };
    flash
        .spec
        .workload
        .ports
        .iter()
        .map(|port| FlashEndpoint {
            name: port.name.clone(),
            protocol: crate::domain::TransportProtocol::Tcp,
            host: hostname.into(),
            port: 443,
        })
        .collect()
}

fn pod_is_ready(pod: &Pod) -> bool {
    pod.metadata.deletion_timestamp.is_none()
        && pod
            .status
            .as_ref()
            .and_then(|status| status.conditions.as_ref())
            .is_some_and(|conditions| {
                conditions
                    .iter()
                    .any(|condition| condition.type_ == "Ready" && condition.status == "True")
            })
}

fn workload_pending_message(pods: &[Pod]) -> Option<String> {
    for pod in pods
        .iter()
        .filter(|pod| pod.metadata.deletion_timestamp.is_none())
    {
        let Some(status) = pod.status.as_ref() else {
            continue;
        };
        if let Some(condition) = status.conditions.as_ref().and_then(|conditions| {
            conditions
                .iter()
                .find(|condition| condition.type_ == "PodScheduled" && condition.status == "False")
        }) {
            return Some(format!(
                "waiting for pod {} to be scheduled ({}): {}",
                pod.name_any(),
                condition.reason.as_deref().unwrap_or("Pending"),
                condition.message.as_deref().unwrap_or("no eligible node")
            ));
        }
    }
    None
}

fn workload_failure_message(pods: &[Pod]) -> Option<String> {
    const FAILURE_REASONS: &[&str] = &[
        "CreateContainerConfigError",
        "CrashLoopBackOff",
        "ErrImagePull",
        "ImagePullBackOff",
        "InvalidImageName",
        "RunContainerError",
    ];

    for pod in pods {
        let Some(status) = pod.status.as_ref() else {
            continue;
        };
        for container in status.container_statuses.iter().flatten() {
            let current_terminated = container
                .state
                .as_ref()
                .and_then(|state| state.terminated.as_ref());
            let crash_loop_terminated = container
                .state
                .as_ref()
                .and_then(|state| state.waiting.as_ref())
                .filter(|waiting| waiting.reason.as_deref() == Some("CrashLoopBackOff"))
                .and(container.last_state.as_ref())
                .and_then(|state| state.terminated.as_ref());
            if let Some(terminated) = current_terminated.or(crash_loop_terminated) {
                let detail = terminated
                    .message
                    .as_deref()
                    .or(terminated.reason.as_deref())
                    .unwrap_or("the image process stopped");
                return Some(if terminated.exit_code == 0 {
                    format!(
                        "pod {} exited: {detail}; configure a long-running command for this service",
                        pod.name_any()
                    )
                } else {
                    format!(
                        "pod {} exited with code {}: {detail}",
                        pod.name_any(),
                        terminated.exit_code
                    )
                });
            }
            let Some(waiting) = container
                .state
                .as_ref()
                .and_then(|state| state.waiting.as_ref())
            else {
                continue;
            };
            let Some(reason) = waiting
                .reason
                .as_deref()
                .filter(|reason| FAILURE_REASONS.contains(reason))
            else {
                continue;
            };
            return Some(format!(
                "pod {} cannot start ({reason}): {}",
                pod.name_any(),
                waiting
                    .message
                    .as_deref()
                    .unwrap_or("container startup failed")
            ));
        }
    }
    None
}

fn workload_restart_message(pods: &[Pod]) -> Option<String> {
    for pod in pods.iter().filter(|pod| pod_is_ready(pod)) {
        let status = pod.status.as_ref()?;
        for container in status.container_statuses.iter().flatten() {
            let Some(terminated) = container
                .last_state
                .as_ref()
                .and_then(|state| state.terminated.as_ref())
            else {
                continue;
            };
            let reason = terminated.reason.as_deref().unwrap_or("process failure");
            return Some(format!(
                "pod {} recovered after container restart {} ({reason}, exit code {})",
                pod.name_any(),
                container.restart_count,
                terminated.exit_code
            ));
        }
    }
    None
}

fn flash_service_for_pod(pod: Pod) -> Option<ObjectRef<FlashService>> {
    let service_instance_id = pod
        .metadata
        .labels
        .as_ref()?
        .get("flash.heterocloud.io/instance")?;
    let namespace = pod.namespace()?;
    Some(ObjectRef::new(&format!("flash-{service_instance_id}")).within(&namespace))
}

#[cfg(test)]
fn desired_service(
    flash: &FlashService,
    owner: &OwnerReference,
) -> Result<Option<Service>, ReconcileError> {
    desired_service_with_hostname(flash, owner, None)
}

fn desired_service_with_hostname(
    flash: &FlashService,
    owner: &OwnerReference,
    hostname: Option<&str>,
) -> Result<Option<Service>, ReconcileError> {
    let workload = &flash.spec.workload;
    if workload.ports.is_empty() {
        return Ok(None);
    }
    let ports = workload
        .ports
        .iter()
        .map(|port| {
            json!({
                "name": port.name,
                "port": port.service_port,
                "protocol": port.protocol.as_kubernetes(),
                "targetPort": port.container_port,
            })
        })
        .collect::<Vec<_>>();
    let mut annotations = BTreeMap::new();
    let mut labels = base_labels(flash);
    if workload.exposure.endpoint_mode == EndpointMode::LoadBalancer {
        let hostname = hostname
            .ok_or_else(|| anyhow::anyhow!("load_balancer requires provider publicDomain"))?;
        annotations.insert(DNS_HOSTNAME, hostname);
        annotations.insert("external-dns.alpha.kubernetes.io/ttl", "60");
        annotations.insert(
            "external-dns.alpha.kubernetes.io/cloudflare-proxied",
            "false",
        );
        labels.insert(DNS_PUBLISH_LABEL.into(), "true".into());
    }
    let (kind, load_balancer_class, external_traffic_policy) = if workload.exposure.kind
        == ExposureType::Public
        && workload.exposure.endpoint_mode != EndpointMode::Web
    {
        annotations.insert(
            TRAFFIC_MODE_ANNOTATION,
            workload.exposure.traffic_mode.as_annotation(),
        );
        (
            "LoadBalancer",
            Some(LOAD_BALANCER_CLASS),
            Some(match workload.exposure.traffic_mode {
                TrafficMode::Forwarded => "Cluster",
                TrafficMode::Direct => "Local",
            }),
        )
    } else {
        ("ClusterIP", None, None)
    };
    let mut spec = json!({
        "type": kind,
        "selector": {"flash.heterocloud.io/instance": flash.spec.service_instance_id},
        "ports": ports,
    });
    if let Some(value) = load_balancer_class {
        spec["allocateLoadBalancerNodePorts"] = json!(false);
        spec["loadBalancerClass"] = json!(value);
    }
    if let Some(value) = external_traffic_policy {
        spec["externalTrafficPolicy"] = json!(value);
    }
    if workload.exposure.kind == ExposureType::Public
        && workload.exposure.endpoint_mode != EndpointMode::Web
        && workload.exposure.has_source_policy()
    {
        let mut source_ranges = workload
            .exposure
            .effective_source_networks()?
            .into_iter()
            .map(|network| network.to_string())
            .collect::<Vec<_>>();
        if source_ranges.is_empty() {
            source_ranges = vec!["0.0.0.0/32".into(), "::/128".into()];
        }
        spec["loadBalancerSourceRanges"] = json!(source_ranges);
    }
    Ok(Some(from_value(json!({
        "apiVersion": "v1",
        "kind": "Service",
        "metadata": {
            "name": flash.name_any(),
            "labels": labels,
            "annotations": annotations,
            "ownerReferences": [owner],
        },
        "spec": spec,
    }))?))
}

#[cfg(test)]
fn desired_network_policy(
    flash: &FlashService,
    owner: &OwnerReference,
) -> Result<NetworkPolicy, ReconcileError> {
    desired_network_policy_with_networks(
        flash,
        owner,
        NetworkPolicyOptions {
            additional_protected_networks: &[],
            dns_networks: &[],
            secret_manager_networks: &[],
            vpc_guard_networks: &[],
            forwarded_ingress_networks: &[],
            activator_namespace: "heterocloud-flash",
            peer_services: &[],
            allow_activator: false,
        },
    )
}

struct NetworkPolicyOptions<'a> {
    additional_protected_networks: &'a [IpNet],
    dns_networks: &'a [IpNet],
    secret_manager_networks: &'a [IpNet],
    vpc_guard_networks: &'a [IpNet],
    forwarded_ingress_networks: &'a [IpNet],
    activator_namespace: &'a str,
    peer_services: &'a [Arc<FlashService>],
    allow_activator: bool,
}

fn desired_network_policy_with_networks(
    flash: &FlashService,
    owner: &OwnerReference,
    options: NetworkPolicyOptions<'_>,
) -> Result<NetworkPolicy, ReconcileError> {
    let NetworkPolicyOptions {
        additional_protected_networks,
        dns_networks,
        secret_manager_networks,
        vpc_guard_networks,
        forwarded_ingress_networks,
        activator_namespace,
        peer_services,
        allow_activator,
    } = options;
    let exposure = &flash.spec.workload.exposure;
    let mut seen_ports = BTreeSet::new();
    let ports = flash
        .spec
        .workload
        .ports
        .iter()
        .filter(|port| seen_ports.insert((port.container_port, port.protocol)))
        .map(|port| {
            json!({
                "protocol": port.protocol.as_kubernetes(),
                "port": port.container_port,
            })
        })
        .collect::<Vec<_>>();
    let mut ingress = if ports.is_empty() {
        Vec::new()
    } else if exposure.endpoint_mode == EndpointMode::Web {
        let mut sources = vec![json!({
            "namespaceSelector": {"matchLabels": {"kubernetes.io/metadata.name": PROXY_NAMESPACE}},
            "podSelector": {"matchLabels": {
                "app.kubernetes.io/name": "envoy",
                "app.kubernetes.io/component": "proxy",
                "app.kubernetes.io/managed-by": "envoy-gateway",
                "gateway.envoyproxy.io/owning-gateway-name": GATEWAY_NAME,
                "gateway.envoyproxy.io/owning-gateway-namespace": GATEWAY_NAMESPACE
            }}
        })];
        if allow_activator {
            sources.push(json!({
                "namespaceSelector": {"matchLabels": {"kubernetes.io/metadata.name": activator_namespace}},
                "podSelector": {"matchLabels": {
                    "app.kubernetes.io/component": "activator",
                    "app.kubernetes.io/part-of": "heterocloud"
                }}
            }));
        }
        vec![json!({
            "from": sources,
            "ports": ports
        })]
    } else {
        match (exposure.kind, exposure.traffic_mode) {
            (ExposureType::Internal, _) if flash.spec.workload.network.is_some() => Vec::new(),
            (ExposureType::Internal, _) => vec![json!({
                "from": [{
                    "podSelector": {"matchLabels": {
                        "flash.heterocloud.io/organization": flash.spec.organization_id
                    }}
                }],
                "ports": ports,
            })],
            (ExposureType::Public, mode) => {
                let mut sources = exposure
                    .public_source_ip_blocks()?
                    .into_iter()
                    .map(|block| {
                        json!({"ipBlock": {
                            "cidr": block.cidr.to_string(),
                            "except": block.except.into_iter().map(|network| network.to_string()).collect::<Vec<_>>(),
                        }})
                    })
                    .collect::<Vec<_>>();
                if mode == TrafficMode::Forwarded {
                    // Cross-node kube-proxy forwarding is source-NATed to the
                    // assigned public node's Flannel address. Permit only
                    // those host /32s, never the complete Pod CIDR.
                    sources.extend(
                        forwarded_ingress_networks
                            .iter()
                            .map(|network| json!({"ipBlock": {"cidr": network.to_string()}})),
                    );
                }
                if sources.is_empty() {
                    Vec::new()
                } else {
                    vec![json!({"from": sources, "ports": ports})]
                }
            }
        }
    };

    let mut egress = Vec::new();
    let mut dns_destinations = dns_networks
        .iter()
        .map(|network| json!({"ipBlock": {"cidr": network.to_string()}}))
        .collect::<Vec<_>>();
    dns_destinations.push(json!({
        "namespaceSelector": {"matchLabels": {"kubernetes.io/metadata.name": "kube-system"}},
        "podSelector": {"matchLabels": {"k8s-app": "kube-dns"}},
    }));
    egress.push(json!({
        "to": dns_destinations,
        "ports": [
            {"protocol": "UDP", "port": 53},
            {"protocol": "TCP", "port": 53}
        ],
    }));
    if !flash.spec.workload.secret_env.is_empty() || !flash.spec.workload.secret_files.is_empty() {
        if secret_manager_networks.is_empty() {
            return Err(ReconcileError::MissingSecretManagerNetwork);
        }
        egress.push(json!({
            "to": secret_manager_networks.iter().map(|network| json!({
                "ipBlock": {"cidr": network.to_string()}
            })).collect::<Vec<_>>(),
            "ports": [{"protocol": "TCP", "port": 443}]
        }));
    }
    if flash.spec.workload.network.is_none() && flash.spec.workload.egress.allow_same_organization {
        egress.push(json!({
            "to": [{
                "podSelector": {"matchLabels": {
                    "flash.heterocloud.io/organization": flash.spec.organization_id
                }}
            }]
        }));
    }
    let destinations = flash
        .spec
        .workload
        .egress
        .destination_ip_blocks(additional_protected_networks)?
        .into_iter()
        .map(|block| {
            json!({"ipBlock": {
                "cidr": block.cidr.to_string(),
                "except": block.except.into_iter().map(|network| network.to_string()).collect::<Vec<_>>(),
            }})
        })
        .collect::<Vec<_>>();
    if flash.spec.workload.network.is_none() && !destinations.is_empty() {
        egress.push(json!({"to": destinations}));
    }

    if flash.spec.workload.network.is_some() {
        if vpc_guard_networks.is_empty() {
            return Err(ReconcileError::Resource(anyhow::anyhow!(
                "VPC node guard addresses are not configured"
            )));
        }
        egress.push(json!({"to": vpc_guard_networks.iter().map(|n| json!({"ipBlock": {"cidr": n.to_string()}})).collect::<Vec<_>>(), "ports": [{"protocol": "TCP", "port": 18083}]}));
    }
    crate::public_peers::append_rules(flash, peer_services, &mut ingress, &mut egress);
    let mut policy: NetworkPolicy = from_value(json!({
        "apiVersion": "networking.k8s.io/v1",
        "kind": "NetworkPolicy",
        "metadata": {
            "name": flash.name_any(),
            "labels": base_labels(flash),
            "ownerReferences": [owner],
        },
        "spec": {
            "podSelector": {
                "matchLabels": {
                    "flash.heterocloud.io/instance": flash.spec.service_instance_id
                }
            },
            "policyTypes": ["Ingress", "Egress"],
            "ingress": ingress,
            "egress": egress,
        }
    }))?;
    normalize_network_policy(&mut policy);
    Ok(policy)
}

fn omit_empty<T>(values: &mut Option<Vec<T>>) {
    if values.as_ref().is_some_and(Vec::is_empty) {
        *values = None;
    }
}

fn normalize_network_policy(policy: &mut NetworkPolicy) {
    let Some(spec) = policy.spec.as_mut() else {
        return;
    };
    // Kubernetes omits empty slices but compares NetworkPolicy specs with reflect.DeepEqual.
    // Sending Some([]) repeatedly therefore increments generation and retriggers our watch.
    omit_empty(&mut spec.ingress);
    omit_empty(&mut spec.egress);
    omit_empty(&mut spec.policy_types);
    for rule in spec.ingress.iter_mut().flatten() {
        omit_empty(&mut rule.ports);
        omit_empty(&mut rule.from);
        for peer in rule.from.iter_mut().flatten() {
            if let Some(block) = peer.ip_block.as_mut() {
                omit_empty(&mut block.except);
            }
        }
    }
    for rule in spec.egress.iter_mut().flatten() {
        omit_empty(&mut rule.ports);
        omit_empty(&mut rule.to);
        for peer in rule.to.iter_mut().flatten() {
            if let Some(block) = peer.ip_block.as_mut() {
                omit_empty(&mut block.except);
            }
        }
    }
}

#[derive(Deserialize)]
struct AssignedIngressNode {
    name: String,
}

async fn assigned_forwarder_networks(
    client: &Client,
    service: Option<&Service>,
) -> Result<Vec<IpNet>, ReconcileError> {
    let Some(encoded) = service
        .and_then(|service| service.metadata.annotations.as_ref())
        .and_then(|annotations| annotations.get(ASSIGNED_NODES_ANNOTATION))
    else {
        return Ok(Vec::new());
    };
    let assigned = serde_json::from_str::<Vec<AssignedIngressNode>>(encoded)
        .context("parse assigned HeteroNetwork ingress nodes")?;
    let assigned_names = assigned
        .into_iter()
        .map(|node| node.name)
        .collect::<BTreeSet<_>>();
    let nodes = Api::<Node>::all(client.clone())
        .list(&ListParams::default())
        .await?;
    let mut networks = BTreeSet::new();
    for node in nodes
        .items
        .iter()
        .filter(|node| assigned_names.contains(&node.name_any()))
    {
        for value in node
            .spec
            .as_ref()
            .and_then(|spec| spec.pod_cidrs.as_deref())
            .unwrap_or_default()
        {
            let cidr = value.parse::<IpNet>().with_context(|| {
                format!("node {} has invalid Pod CIDR {value}", node.name_any())
            })?;
            networks.insert(IpNet::from(cidr.network()));
            if let Some(first_host) = cidr.hosts().next() {
                networks.insert(IpNet::from(first_host));
            }
        }
        for address in node
            .status
            .as_ref()
            .and_then(|status| status.addresses.as_deref())
            .unwrap_or_default()
            .iter()
            .filter(|address| address.type_ == "InternalIP")
        {
            let address = address
                .address
                .parse::<std::net::IpAddr>()
                .with_context(|| format!("node {} has invalid internal IP", node.name_any()))?;
            networks.insert(IpNet::from(address));
        }
    }
    Ok(networks.into_iter().collect())
}

fn private_endpoints(flash: &FlashService) -> Vec<FlashEndpoint> {
    if flash.spec.workload.network.is_none() {
        return Vec::new();
    }
    let Some(host) = flash.annotations().get("vpc.heterocloud.io/private-dns") else {
        return Vec::new();
    };
    flash
        .spec
        .workload
        .ports
        .iter()
        .map(|p| FlashEndpoint {
            name: p.name.clone(),
            protocol: p.protocol,
            host: host.clone(),
            port: p.container_port,
        })
        .collect()
}

fn service_endpoints(
    flash: &FlashService,
    service: &Service,
    hostname: Option<&str>,
) -> Vec<FlashEndpoint> {
    if flash.spec.workload.exposure.endpoint_mode == EndpointMode::Web {
        return Vec::new();
    }
    let mut hosts = match flash.spec.workload.exposure.kind {
        ExposureType::Internal => service
            .spec
            .as_ref()
            .and_then(|spec| spec.cluster_ip.as_deref())
            .filter(|value| !value.is_empty() && *value != "None")
            .map(|_| {
                vec![format!(
                    "{}.{}.svc.cluster.local",
                    flash.name_any(),
                    flash.namespace().as_deref().unwrap_or("default")
                )]
            })
            .unwrap_or_default(),
        ExposureType::Public => service
            .status
            .as_ref()
            .and_then(|status| status.load_balancer.as_ref())
            .and_then(|status| status.ingress.as_ref())
            .map(|entries| {
                entries
                    .iter()
                    .filter_map(|entry| entry.ip.clone().or_else(|| entry.hostname.clone()))
                    .collect()
            })
            .unwrap_or_default(),
    };
    if flash.spec.workload.exposure.endpoint_mode == EndpointMode::LoadBalancer {
        hosts = if hosts.is_empty() {
            Vec::new()
        } else {
            hostname.into_iter().map(str::to_owned).collect()
        };
    }
    hosts
        .into_iter()
        .flat_map(|host| {
            flash
                .spec
                .workload
                .ports
                .iter()
                .map(move |port| FlashEndpoint {
                    name: port.name.clone(),
                    protocol: port.protocol,
                    host: host.clone(),
                    port: port.service_port,
                })
        })
        .collect()
}

fn base_labels(flash: &FlashService) -> BTreeMap<String, String> {
    let mut labels = BTreeMap::from([
        ("app.kubernetes.io/name".into(), "heterocloud-flash".into()),
        ("app.kubernetes.io/managed-by".into(), FIELD_MANAGER.into()),
        (
            "flash.heterocloud.io/instance".into(),
            flash.spec.service_instance_id.clone(),
        ),
        (
            "flash.heterocloud.io/organization".into(),
            flash.spec.organization_id.clone(),
        ),
    ]);
    if let Some(network) = &flash.spec.workload.network {
        labels.insert(
            "vpc.heterocloud.io/network".into(),
            network.vpc_id.to_string(),
        );
    }
    labels
}

fn from_value<T>(value: Value) -> Result<T, ReconcileError>
where
    T: serde::de::DeserializeOwned,
{
    serde_json::from_value(value)
        .context("construct Kubernetes resource")
        .map_err(ReconcileError::Resource)
}

impl TrafficMode {
    const fn as_annotation(self) -> &'static str {
        match self {
            Self::Forwarded => "forwarded",
            Self::Direct => "direct",
        }
    }
}

#[derive(Debug, Error)]
pub enum ReconcileError {
    #[error(transparent)]
    Backup(#[from] crate::backups::BackupError),
    #[error("FlashService is missing a controller owner reference")]
    MissingOwnerReference,
    #[error("FlashService has an invalid service instance ID")]
    InvalidServiceId,
    #[error("Flash secret environment variables require configured Secret Manager gateway CIDRs")]
    MissingSecretManagerNetwork,
    #[error("Flash secret environment variables require a workload command")]
    MissingWorkloadCommand,
    #[error("Flash secret environment variables require a helper image")]
    MissingHelperImage,
    #[error("Flash secret environment variables require an inspected image architecture")]
    MissingImageArchitecture,
    #[error("replica count cannot be represented by Kubernetes")]
    InvalidReplicaCount,
    #[error("disk budget cannot be represented in bytes")]
    StorageBudgetOverflow,
    #[error("persistent_storage_gib requires a configured persistent storage class")]
    PersistentStorageUnavailable,
    #[error(
        "persistent disks cannot be shrunk; choose a size at least as large as the existing disk and increase the total disk budget if necessary; existing data was preserved"
    )]
    PersistentStorageCannotShrink,
    #[error("disk budget cannot provide the requested container filesystem and persistent storage")]
    InsufficientWritableStorage,
    #[error(
        "the updated image and container filesystem do not fit alongside the existing persistent disk; increase the disk limit or reduce the explicit container filesystem size; the running workload and persistent data were preserved"
    )]
    PersistentStorageExceedsBudget,
    #[error(
        "persistent volume storage quantity is missing, invalid, or exceeds the supported byte range"
    )]
    InvalidStorageQuantity,
    #[error(transparent)]
    Kubernetes(#[from] kube::Error),
    #[error(transparent)]
    Resource(#[from] anyhow::Error),
    #[error(transparent)]
    Validation(#[from] ValidationError),
}

#[cfg(test)]
mod tests {
    use std::{collections::BTreeMap, time::Duration};

    use k8s_openapi::api::{
        apps::v1::Deployment,
        core::v1::{Pod, Service},
    };
    use k8s_openapi::apimachinery::pkg::apis::meta::v1::OwnerReference;
    use kube::runtime::controller::Action;
    use serde_json::{Value, json};

    use super::{
        AdminVolumeMount, DeploymentOptions, GIB_BYTES, NetworkPolicyOptions,
        claim_needs_storage_update, claim_storage, desired_deployment, desired_network_policy,
        desired_network_policy_with_networks, desired_persistent_volume_claim,
        desired_secret_service_account, desired_service, gpu_job_state, persistent_resize_pending,
        projected_weekly_usage, status_patch, storage_allocation, storage_allocation_retaining,
        storage_quantity_bytes, update_workload_status, validate_admin_volume_mounts,
        verified_image_from_peer, workload_failure_message, workload_restart_message,
    };
    use crate::{
        GPU_READY_LABEL, GPU_RESOURCE_NAME, GPU_RUNTIME_CLASS_NAME, LOAD_BALANCER_CLASS,
        RUNTIME_CLASS_NAME,
        crd::{
            FlashGpuAssignment, FlashGpuJob, FlashGpuJobPhase, FlashGpuJobSpec, FlashGpuJobStatus,
            FlashGpuWeeklyUsage, FlashService, FlashServicePhase, FlashServiceSpec,
            FlashServiceStatus, FlashWeeklyUsage,
        },
        domain::{
            ExposureType, FlashEgress, FlashExposure, FlashPort, FlashSpec, TrafficMode,
            TransportProtocol,
        },
    };

    #[test]
    fn historical_failed_pod_does_not_poison_a_healthy_replacement() -> anyhow::Result<()> {
        let failed: Pod = serde_json::from_value(
            json!({"metadata":{"name":"retired"},"status":{"phase":"Failed","containerStatuses":[{"name":"workload","image":"app","imageID":"old","ready":false,"restartCount":0,"state":{"terminated":{"exitCode":137,"reason":"OOMKilled"}}}]}}),
        )?;
        let healthy: Pod = serde_json::from_value(
            json!({"metadata":{"name":"replacement"},"status":{"phase":"Running","conditions":[{"type":"Ready","status":"True"}]}}),
        )?;
        let deployment: Deployment =
            serde_json::from_value(json!({"status":{"availableReplicas":1}}))?;
        let mut status = FlashServiceStatus {
            desired_replicas: 1,
            ..FlashServiceStatus::default()
        };
        update_workload_status(
            &mut status,
            &[failed.clone(), healthy],
            &deployment,
            true,
            false,
        );
        assert_eq!(status.phase, FlashServicePhase::Ready);
        assert!(status.diagnostics.is_empty());
        let flash = service(TrafficMode::Forwarded);
        assert!(super::explicit_stop_status(&flash, &[failed], true).stopped);
        Ok(())
    }

    #[test]
    fn actual_old_revision_allocation_remains_billable_during_a_failed_update() -> anyhow::Result<()>
    {
        let pod: Pod = serde_json::from_value(
            json!({"metadata":{"name":"old"},"spec":{"containers":[{"name":"workload","resources":{"requests":{"cpu":"4","memory":"8Gi","nvidia.com/gpu":"1"}}}]},"status":{"phase":"Running"}}),
        )?;
        let (cpu, memory, gpu) = super::running_allocation(&[pod])?;
        assert_eq!((cpu, memory, gpu), (4000, 8192, 1));
        let mut flash = service(TrafficMode::Forwarded);
        flash.spec.workload.cpu_millis = 10;
        flash.spec.workload.memory_mib = 16;
        let now = 1_800_000_000;
        flash.status = Some(FlashServiceStatus {
            phase: FlashServicePhase::Error,
            ready_replicas: 0,
            allocated_cpu_millis: Some(cpu),
            allocated_memory_mib: Some(memory),
            allocated_gpu_count: Some(gpu),
            weekly_usage: Some(FlashWeeklyUsage {
                week_started_at: super::utc_week_start(now),
                cpu_millicore_seconds: 0,
                memory_mib_seconds: 0,
                gpu_seconds: 0,
                last_metered_at: now - 10,
                max_cpu_millicore_seconds: 1_000_000,
                max_memory_mib_seconds: 1_000_000,
                max_gpu_seconds: 1000,
            }),
            ..FlashServiceStatus::default()
        });
        let usage = projected_weekly_usage(&flash, now);
        assert_eq!(usage.cpu_millicore_seconds, 40_000);
        assert_eq!(usage.memory_mib_seconds, 81_920);
        assert_eq!(usage.gpu_seconds, 10);
        Ok(())
    }

    #[test]
    fn stateful_updates_drain_and_stateless_updates_keep_a_healthy_old_revision()
    -> anyhow::Result<()> {
        let mut flash = service(TrafficMode::Forwarded);
        flash.spec.workload.ports[0].protocol = TransportProtocol::Tcp;
        let persistent = desired_deployment(
            &flash,
            &owner(),
            "example/app@sha256:good",
            GIB_BYTES,
            DeploymentOptions {
                persistent_volume_claim: Some("home"),
                ..Default::default()
            },
        )?;
        let value = serde_json::to_value(&persistent)?;
        assert_eq!(value["spec"]["strategy"]["type"], "Recreate");
        assert!(value["spec"]["template"]["spec"]["containers"][0]["readinessProbe"].is_object());
        assert_eq!(value["spec"]["minReadySeconds"], 5);
        flash.spec.workload.deployment = Some(crate::deployment::DeploymentPolicy {
            stateless: true,
            strategy: "rolling".into(),
            ..Default::default()
        });
        let rolling = serde_json::to_value(desired_deployment(
            &flash,
            &owner(),
            "example/app@sha256:new",
            GIB_BYTES,
            DeploymentOptions::default(),
        )?)?;
        assert_eq!(
            rolling["spec"]["strategy"]["rollingUpdate"]["maxUnavailable"],
            0
        );
        assert_eq!(rolling["spec"]["strategy"]["rollingUpdate"]["maxSurge"], 1);
        let mut legacy = persistent.clone();
        let spec = legacy
            .spec
            .as_mut()
            .ok_or_else(|| anyhow::anyhow!("spec"))?
            .template
            .spec
            .as_mut()
            .ok_or_else(|| anyhow::anyhow!("pod"))?;
        spec.containers[0].readiness_probe = None;
        spec.containers[0].startup_probe = None;
        let mut desired = persistent;
        super::preserve_legacy_probe_fields(&legacy, &mut desired);
        assert_eq!(
            legacy.spec.as_ref().map(|s| &s.template),
            desired.spec.as_ref().map(|s| &s.template),
            "a controller upgrade must not restart existing user containers"
        );
        Ok(())
    }

    #[test]
    fn liveness_is_opt_in_and_uses_its_own_probe() -> anyhow::Result<()> {
        let mut flash = service(TrafficMode::Forwarded);
        let render = |flash: &FlashService| {
            desired_deployment(
                flash,
                &owner(),
                "example/app@sha256:good",
                GIB_BYTES,
                DeploymentOptions::default(),
            )
        };
        let workload = |deployment: &Deployment| -> anyhow::Result<Value> {
            let deployment = serde_json::to_value(deployment)?;
            Ok(deployment["spec"]["template"]["spec"]["containers"][0].clone())
        };
        let original = render(&flash)?;
        assert!(workload(&original)?["livenessProbe"].is_null());

        flash.spec.workload.deployment = Some(serde_json::from_value(json!({
            "health_check": {"port": 8080, "path": "/ready"},
            "liveness_check": {
                "port": 9090,
                "path": "/live",
                "period_seconds": 15,
                "timeout_seconds": 3,
                "failure_threshold": 4
            }
        }))?);
        flash.spec.workload.validate()?;
        let configured = render(&flash)?;
        let container = workload(&configured)?;
        assert_eq!(container["startupProbe"]["httpGet"]["path"], "/ready");
        assert_eq!(container["readinessProbe"]["httpGet"]["port"], 8080);
        assert_eq!(container["livenessProbe"]["httpGet"]["port"], 9090);
        assert_eq!(container["livenessProbe"]["httpGet"]["path"], "/live");
        assert_eq!(container["livenessProbe"]["periodSeconds"], 15);
        assert_eq!(container["livenessProbe"]["timeoutSeconds"], 3);
        assert_eq!(container["livenessProbe"]["failureThreshold"], 4);
        assert!(container["livenessProbe"]["httpGet"].get("host").is_none());

        let mut same_generation = original;
        super::preserve_legacy_probe_fields(&configured, &mut same_generation);
        assert_eq!(
            workload(&same_generation)?["livenessProbe"],
            container["livenessProbe"]
        );
        Ok(())
    }

    #[test]
    fn liveness_on_a_udp_service_still_waits_for_startup() -> anyhow::Result<()> {
        let mut flash = service(TrafficMode::Forwarded);
        flash.spec.workload.deployment = Some(serde_json::from_value(json!({
            "liveness_check": {"port": 9090}
        }))?);
        flash.spec.workload.validate()?;
        let deployment = serde_json::to_value(desired_deployment(
            &flash,
            &owner(),
            "example/app@sha256:good",
            GIB_BYTES,
            DeploymentOptions::default(),
        )?)?;
        let container = &deployment["spec"]["template"]["spec"]["containers"][0];
        assert!(container["readinessProbe"].is_null());
        assert_eq!(container["startupProbe"]["tcpSocket"]["port"], 9090);
        assert_eq!(container["livenessProbe"]["tcpSocket"]["port"], 9090);
        assert_eq!(container["livenessProbe"]["periodSeconds"], 10);
        assert_eq!(container["livenessProbe"]["timeoutSeconds"], 1);
        assert_eq!(container["livenessProbe"]["failureThreshold"], 3);
        Ok(())
    }

    #[tokio::test]
    async fn status_clear_converges_and_stale_replica_cannot_restore_image_cache()
    -> Result<(), Box<dyn std::error::Error>> {
        use kube::{Api, Client, client::Body};
        use std::sync::{Arc, Mutex};

        let mut flash = service(TrafficMode::Forwarded);
        flash.metadata.resource_version = Some("10".into());
        flash.status = Some(FlashServiceStatus {
            observed_generation: 1,
            resolved_image: Some("example.invalid/old@sha256:old".into()),
            image_size_bytes: Some(1024),
            writable_storage_bytes: Some(10 * crate::image::GIB_BYTES - 1024),
            ..FlashServiceStatus::default()
        });
        flash.spec.desired_generation = 2;
        let state = Arc::new(Mutex::new((serde_json::to_value(&flash)?, 0usize)));
        let server_state = state.clone();
        let client = Client::new(
            tower::service_fn(move |request: http::Request<Body>| {
                let state = server_state.clone();
                async move {
                    assert_eq!(request.method(), http::Method::PATCH);
                    assert!(request.uri().path().ends_with("/status"));
                    assert_eq!(
                        request.headers()[http::header::CONTENT_TYPE],
                        "application/merge-patch+json"
                    );
                    let patch: Value =
                        serde_json::from_slice(&request.into_body().collect_bytes().await?)?;
                    let mut state = state
                        .lock()
                        .map_err(|_| std::io::Error::other("poisoned state"))?;
                    state.1 += 1;
                    let response = if patch["metadata"]["resourceVersion"]
                        != state.0["metadata"]["resourceVersion"]
                    {
                        http::Response::builder().status(409).body(Body::from(serde_json::to_vec(&json!({
                        "apiVersion": "v1", "kind": "Status", "status": "Failure",
                        "reason": "Conflict", "message": "stale resourceVersion", "code": 409
                    }))?))?
                    } else {
                        // Status has scalar/array fields only; emulate JSON merge deletion.
                        for (key, value) in patch["status"]
                            .as_object()
                            .ok_or_else(|| std::io::Error::other("missing status"))?
                        {
                            if value.is_null() {
                                state.0["status"]
                                    .as_object_mut()
                                    .ok_or_else(|| std::io::Error::other("missing status"))?
                                    .remove(key);
                            } else {
                                state.0["status"][key] = value.clone();
                            }
                        }
                        state.0["metadata"]["resourceVersion"] = json!("11");
                        http::Response::builder().body(Body::from(serde_json::to_vec(&state.0)?))?
                    };
                    Ok::<_, Box<dyn std::error::Error + Send + Sync>>(response)
                }
            }),
            "test",
        );
        let api = Api::<FlashService>::namespaced(client, "test");
        let desired = FlashServiceStatus {
            observed_generation: 2,
            message: Some("waiting for image inspection".into()),
            ..FlashServiceStatus::default()
        };
        super::patch_status_if_changed(&api, &flash, desired.clone()).await?;
        let updated: FlashService = serde_json::from_value(
            state
                .lock()
                .map_err(|_| std::io::Error::other("poisoned state"))?
                .0
                .clone(),
        )?;
        assert_eq!(updated.status.as_ref(), Some(&desired));
        assert!(super::cached_image_inspection(&updated, 10 * crate::image::GIB_BYTES).is_none());
        super::patch_status_if_changed(&api, &updated, desired).await?;
        assert_eq!(
            state
                .lock()
                .map_err(|_| std::io::Error::other("poisoned state"))?
                .1,
            1
        );

        let stale_desired = FlashServiceStatus {
            phase: FlashServicePhase::Ready,
            ..flash
                .status
                .clone()
                .ok_or_else(|| std::io::Error::other("missing status"))?
        };
        assert!(matches!(
            super::patch_status_if_changed(&api, &flash, stale_desired).await,
            Err(super::ReconcileError::Kubernetes(kube::Error::Api(response))) if response.code == 409
        ));
        let persisted: FlashService = serde_json::from_value(
            state
                .lock()
                .map_err(|_| std::io::Error::other("poisoned state"))?
                .0
                .clone(),
        )?;
        assert_eq!(persisted.status, updated.status);
        Ok(())
    }

    fn service(mode: TrafficMode) -> FlashService {
        FlashService::new(
            "flash-00000000-0000-0000-0000-000000000001",
            FlashServiceSpec {
                desired_generation: 1,
                display_name: "UDP echo".into(),
                organization_id: "00000000-0000-0000-0000-000000000002".into(),
                project_id: "00000000-0000-0000-0000-000000000003".into(),
                service_instance_id: "00000000-0000-0000-0000-000000000001".into(),
                subject_id: Some("00000000-0000-0000-0000-000000000004".into()),
                quota_user_id: None,
                policy: crate::crd::FlashServicePolicy::default(),
                workload: FlashSpec {
                    stopped: false,
                    region: "heteronet-global".into(),
                    image: "example.invalid/udp:v1".into(),
                    task_role: None,
                    replicas: 3,
                    autoscaling: None,
                    cpu_millis: 250,
                    memory_mib: 128,
                    gpu_type: None,
                    gpu_count: 0,
                    ephemeral_storage_gib: 10,
                    rootfs_storage_gib: None,
                    persistent_storage_gib: None,
                    deployment: None,
                    restore_from_backup_id: None,
                    ports: vec![FlashPort {
                        name: "game-udp".into(),
                        protocol: TransportProtocol::Udp,
                        container_port: 7777,
                        service_port: 7777,
                    }],
                    exposure: FlashExposure {
                        authentication: None,
                        endpoint_mode: crate::domain::EndpointMode::Ip,
                        kind: ExposureType::Public,
                        traffic_mode: mode,
                        allowed_source_cidrs: Vec::new(),
                        denied_source_cidrs: Vec::new(),
                    },
                    egress: FlashEgress::default(),
                    public_peers: None,
                    network: None,
                    env: BTreeMap::new(),
                    secret_env: BTreeMap::new(),
                    secret_files: BTreeMap::new(),
                    command: Vec::new(),
                    args: Vec::new(),
                    metadata: BTreeMap::new(),
                },
            },
        )
    }

    #[test]
    fn zone_spread_uses_eligible_domains_and_preserves_existing_revisions() -> anyhow::Result<()> {
        let mut flash = service(TrafficMode::Forwarded);
        flash.spec.workload.replicas = 2;
        let render = |flash: &FlashService, mode, claim| {
            desired_deployment(
                flash,
                &owner(),
                "example.invalid/app:v1",
                GIB_BYTES,
                DeploymentOptions {
                    zone_spread: mode,
                    network_spread: super::ZoneSpreadMode::Disabled,
                    persistent_volume_claim: claim,
                    ..Default::default()
                },
            )
        };
        let preferred = render(&flash, super::ZoneSpreadMode::Preferred, None)?;
        let required = render(&flash, super::ZoneSpreadMode::Required, None)?;
        let constraints = serde_json::to_value(&required)?;
        let zone = &constraints["spec"]["template"]["spec"]["topologySpreadConstraints"][1];
        assert_eq!(zone["topologyKey"], "topology.kubernetes.io/zone");
        assert_eq!(zone["whenUnsatisfiable"], "DoNotSchedule");
        assert_eq!(zone["minDomains"], 2);
        assert_eq!(zone["nodeTaintsPolicy"], "Honor");
        assert_eq!(zone["nodeAffinityPolicy"], "Honor");
        assert_eq!(
            zone["labelSelector"]["matchLabels"]["flash.heterocloud.io/instance"],
            flash.spec.service_instance_id
        );
        let soft = serde_json::to_value(&preferred)?;
        assert_eq!(
            soft["spec"]["template"]["spec"]["topologySpreadConstraints"][1]["whenUnsatisfiable"],
            "ScheduleAnyway"
        );
        assert!(
            soft["spec"]["template"]["spec"]["topologySpreadConstraints"][1]
                .get("minDomains")
                .is_none()
        );

        let persistent = serde_json::to_value(render(
            &flash,
            super::ZoneSpreadMode::Required,
            Some("home"),
        )?)?;
        assert_eq!(
            persistent["spec"]["template"]["spec"]["topologySpreadConstraints"]
                .as_array()
                .map(Vec::len),
            Some(1)
        );
        flash.spec.workload.replicas = 1;
        let single = serde_json::to_value(render(&flash, super::ZoneSpreadMode::Required, None)?)?;
        assert_eq!(
            single["spec"]["template"]["spec"]["topologySpreadConstraints"]
                .as_array()
                .map(Vec::len),
            Some(1)
        );
        flash.spec.workload.autoscaling = Some(crate::domain::FlashAutoscaling {
            min_replicas: 1,
            max_replicas: 2,
            target_cpu_utilization_percent: Some(80),
            target_memory_utilization_percent: None,
            idle_timeout_seconds: 900,
        });
        let autoscaled =
            serde_json::to_value(render(&flash, super::ZoneSpreadMode::Preferred, None)?)?;
        assert_eq!(
            autoscaled["spec"]["template"]["spec"]["topologySpreadConstraints"]
                .as_array()
                .map(Vec::len),
            Some(2)
        );

        flash.spec.workload.autoscaling = None;
        flash.spec.workload.replicas = 2;
        let old = render(&flash, super::ZoneSpreadMode::Disabled, None)?;
        let mut next = render(&flash, super::ZoneSpreadMode::Required, None)?;
        super::preserve_legacy_probe_fields(&old, &mut next);
        assert_eq!(
            old.spec.as_ref().map(|s| &s.template.spec),
            next.spec.as_ref().map(|s| &s.template.spec)
        );

        // The isolated multi-node scheduler test consumes manifests generated
        // by the real controller rather than duplicating its scheduling policy.
        if let Some(directory) = std::env::var_os("FLASH_ZONE_E2E_OUTPUT") {
            let directory = std::path::PathBuf::from(directory);
            std::fs::create_dir_all(&directory)?;
            std::fs::write(
                directory.join("preferred.json"),
                serde_json::to_vec(&preferred)?,
            )?;
            std::fs::write(
                directory.join("required.json"),
                serde_json::to_vec(&required)?,
            )?;
            for (name, network_spread) in [
                ("network-preferred.json", super::ZoneSpreadMode::Preferred),
                ("network-required.json", super::ZoneSpreadMode::Required),
            ] {
                let deployment = desired_deployment(
                    &flash,
                    &owner(),
                    "example.invalid/app:v1",
                    GIB_BYTES,
                    DeploymentOptions {
                        zone_spread: super::ZoneSpreadMode::Preferred,
                        network_spread,
                        ..Default::default()
                    },
                )?;
                std::fs::write(directory.join(name), serde_json::to_vec(&deployment)?)?;
            }
        }
        Ok(())
    }

    #[test]
    fn network_spread_is_independent_of_the_physical_zone() -> anyhow::Result<()> {
        let mut flash = service(TrafficMode::Forwarded);
        flash.spec.workload.replicas = 2;
        let deployment = desired_deployment(
            &flash,
            &owner(),
            "example.invalid/app:v1",
            GIB_BYTES,
            DeploymentOptions {
                zone_spread: super::ZoneSpreadMode::Preferred,
                network_spread: super::ZoneSpreadMode::Required,
                ..Default::default()
            },
        )?;
        let json = serde_json::to_value(deployment)?;
        let constraints = json["spec"]["template"]["spec"]["topologySpreadConstraints"]
            .as_array()
            .ok_or_else(|| anyhow::anyhow!("missing placement constraints"))?;
        assert_eq!(constraints.len(), 3);
        assert_eq!(constraints[1]["topologyKey"], "topology.kubernetes.io/zone");
        assert_eq!(constraints[1]["whenUnsatisfiable"], "ScheduleAnyway");
        assert_eq!(
            constraints[2]["topologyKey"],
            "heteronetwork.io/network-domain"
        );
        assert_eq!(constraints[2]["whenUnsatisfiable"], "DoNotSchedule");
        assert_eq!(constraints[2]["minDomains"], 2);
        assert_eq!(constraints[2]["nodeTaintsPolicy"], "Honor");
        assert_eq!(constraints[2]["nodeAffinityPolicy"], "Honor");
        Ok(())
    }

    #[test]
    fn weekly_member_totals_include_deleted_services_without_double_counting_peers() {
        use crate::crd::{FlashUsageRecord, FlashUsageRecordSpec};
        let now = 1_800_000_000;
        let week = super::utc_week_start(now);
        let mut flash = service(TrafficMode::Forwarded);
        flash.spec.quota_user_id = Some("user-a".into());
        let mut peer = flash.clone();
        peer.spec.service_instance_id = "peer".into();
        let mut other = flash.clone();
        other.spec.service_instance_id = "other".into();
        other.spec.quota_user_id = Some("user-b".into());
        let usage = |cpu| FlashWeeklyUsage {
            week_started_at: week,
            cpu_millicore_seconds: cpu,
            memory_mib_seconds: cpu * 2,
            gpu_seconds: cpu * 3,
            last_metered_at: now,
            max_cpu_millicore_seconds: 1000,
            max_memory_mib_seconds: 1000,
            max_gpu_seconds: 1000,
        };
        let record = |id: &str, user: Option<&str>, cpu| {
            FlashUsageRecord::new(
                id,
                FlashUsageRecordSpec {
                    service_instance_id: id.into(),
                    organization_id: flash.spec.organization_id.clone(),
                    project_id: flash.spec.project_id.clone(),
                    quota_user_id: user.map(str::to_owned),
                    display_name: id.into(),
                    cpu_millis: 0,
                    memory_mib: 0,
                    gpu_count: 0,
                    usage: usage(cpu),
                },
            )
        };
        // The missing owner on the first record is recovered only from a live
        // peer; the deleted record carries its own immutable owner.
        let records = vec![
            record("peer", None, 10),
            record("deleted", Some("user-a"), 20),
            record("other", Some("user-b"), 40),
        ];
        let totals = super::weekly_totals(&flash, now, week, &[peer, other], &records);
        assert_eq!(
            (
                totals.organization_cpu,
                totals.organization_memory,
                totals.organization_gpu
            ),
            (70, 140, 210)
        );
        assert_eq!(
            (totals.member_cpu, totals.member_memory, totals.member_gpu),
            (30, 60, 90)
        );
        flash.spec.quota_user_id = Some("user-b".into());
        let totals = super::weekly_totals(&flash, now, week, &[], &records);
        assert_eq!(totals.member_cpu, 40);

        let mut deleted_from_another_account = record("other-account-deleted", Some("user-b"), 50);
        deleted_from_another_account.spec.organization_id = "account-b".into();
        let mut unrelated = record("unrelated", Some("user-b"), 500);
        unrelated.spec.organization_id = "account-c".into();
        let mut group_records = records;
        group_records.push(deleted_from_another_account);
        group_records.push(unrelated);
        flash.spec.policy.cloud_organization =
            Some(crate::crd::FlashCloudOrganizationWeeklyLimits {
                account_ids: vec![flash.spec.organization_id.clone(), "account-b".into()],
                max_weekly_cpu_millicore_seconds: 100,
                max_weekly_memory_mib_seconds: 200,
                max_weekly_gpu_seconds: 300,
            });
        let totals = super::weekly_totals(&flash, now, week, &[], &group_records);
        assert_eq!((totals.organization_cpu, totals.member_cpu), (70, 40));
        assert_eq!(
            (
                totals.cloud_organization_cpu,
                totals.cloud_organization_memory,
                totals.cloud_organization_gpu
            ),
            (120, 240, 360)
        );
    }

    #[tokio::test]
    async fn weekly_meter_enforces_shared_usage_across_accounts()
    -> Result<(), Box<dyn std::error::Error>> {
        use crate::crd::{
            FlashCloudOrganizationWeeklyLimits, FlashUsageRecord, FlashUsageRecordSpec,
        };
        use kube::{Api, Client, client::Body};
        let now = 1_800_000_000;
        let week = super::utc_week_start(now);
        let mut flash = service(TrafficMode::Forwarded);
        flash.spec.workload.gpu_count = 1;
        let account_b = "00000000-0000-0000-0000-000000000009";
        let record = |id: &str, account: &str, cpu| {
            FlashUsageRecord::new(
                id,
                FlashUsageRecordSpec {
                    service_instance_id: id.into(),
                    organization_id: account.into(),
                    project_id: flash.spec.project_id.clone(),
                    quota_user_id: None,
                    display_name: id.into(),
                    cpu_millis: 0,
                    memory_mib: 0,
                    gpu_count: 0,
                    usage: FlashWeeklyUsage {
                        week_started_at: week,
                        cpu_millicore_seconds: cpu,
                        memory_mib_seconds: cpu * 2,
                        gpu_seconds: cpu * 3,
                        last_metered_at: now,
                        max_cpu_millicore_seconds: 1000,
                        max_memory_mib_seconds: 1000,
                        max_gpu_seconds: 1000,
                    },
                },
            )
        };
        let records = vec![
            record("account-a-deleted", &flash.spec.organization_id, 70),
            record("account-b-deleted", account_b, 50),
        ];
        let service_value = serde_json::to_value(&flash)?;
        let record_values = serde_json::to_value(&records)?;
        let client = Client::new(
            tower::service_fn(move |request: http::Request<Body>| {
                let service_value = service_value.clone();
                let record_values = record_values.clone();
                async move {
                    let (status, body) = if request.method() == http::Method::PATCH {
                        (
                            200,
                            serde_json::from_slice::<Value>(
                                &request.into_body().collect_bytes().await?,
                            )?,
                        )
                    } else if request.uri().path().ends_with("/flashservices") {
                        (
                            200,
                            json!({"apiVersion":"flash.heterocloud.io/v1alpha1", "kind":"FlashServiceList", "metadata":{}, "items":[service_value]}),
                        )
                    } else if request.uri().path().ends_with("/flashusagerecords") {
                        (
                            200,
                            json!({"apiVersion":"flash.heterocloud.io/v1alpha1", "kind":"FlashUsageRecordList", "metadata":{}, "items":record_values}),
                        )
                    } else {
                        (
                            404,
                            json!({"apiVersion":"v1", "kind":"Status", "status":"Failure", "reason":"NotFound", "message":"not found", "code":404}),
                        )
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
        let services = Api::namespaced(client.clone(), "test");
        let usage_records = Api::namespaced(client, "test");
        let account_only =
            super::meter_weekly_usage(&services, &usage_records, &flash, now).await?;
        assert!(
            !account_only.cpu_exhausted
                && !account_only.memory_exhausted
                && !account_only.gpu_exhausted
        );
        flash.spec.policy.cloud_organization = Some(FlashCloudOrganizationWeeklyLimits {
            account_ids: vec![flash.spec.organization_id.clone(), account_b.into()],
            max_weekly_cpu_millicore_seconds: 100,
            max_weekly_memory_mib_seconds: 200,
            max_weekly_gpu_seconds: 300,
        });
        let group = super::meter_weekly_usage(&services, &usage_records, &flash, now).await?;
        assert!(group.cpu_exhausted && group.memory_exhausted && group.gpu_exhausted);
        assert_eq!(group.gpu_remaining_seconds, 0);
        Ok(())
    }

    #[test]
    fn immutable_image_metadata_is_reused_with_a_new_disk_budget() -> anyhow::Result<()> {
        let mut peer = service(TrafficMode::Forwarded);
        peer.spec.workload.image =
            format!("registry.example.test/org/app@sha256:{}", "a".repeat(64));
        peer.status = Some(FlashServiceStatus {
            resolved_image: Some(peer.spec.workload.image.clone()),
            image_size_bytes: Some(GIB_BYTES),
            image_entrypoint: Some(vec!["/entrypoint".into()]),
            image_cmd: Some(vec!["bash".into()]),
            image_architecture: Some("amd64".into()),
            ..Default::default()
        });
        let mut destination = peer.clone();
        destination.spec.desired_generation = 2;
        destination.status = None;
        let inspection = verified_image_from_peer(&destination, &peer, 4 * GIB_BYTES)
            .ok_or_else(|| anyhow::anyhow!("verified immutable metadata missing"))?;
        assert_eq!(inspection.writable_storage_bytes, 3 * GIB_BYTES);
        assert_eq!(inspection.image_entrypoint, vec!["/entrypoint"]);
        assert_eq!(inspection.image_cmd, vec!["bash"]);

        assert!(verified_image_from_peer(&destination, &peer, GIB_BYTES).is_none());
        destination.spec.organization_id = "another-organization".into();
        assert!(verified_image_from_peer(&destination, &peer, 4 * GIB_BYTES).is_none());
        destination.spec.organization_id = peer.spec.organization_id.clone();
        peer.status
            .as_mut()
            .ok_or_else(|| anyhow::anyhow!("missing status"))?
            .image_cmd = None;
        assert!(verified_image_from_peer(&destination, &peer, 4 * GIB_BYTES).is_none());
        Ok(())
    }

    #[test]
    fn mutable_wrong_repository_and_mismatched_resolved_images_never_supply_metadata()
    -> anyhow::Result<()> {
        let pinned = format!("registry.example.test/org/app@sha256:{}", "a".repeat(64));
        let mut peer = service(TrafficMode::Forwarded);
        peer.spec.workload.image = pinned.clone();
        peer.status = Some(FlashServiceStatus {
            resolved_image: Some(pinned.clone()),
            image_size_bytes: Some(GIB_BYTES),
            image_entrypoint: Some(vec![]),
            image_cmd: Some(vec![]),
            image_architecture: Some("amd64".into()),
            ..Default::default()
        });
        let mut destination = peer.clone();
        for image in [
            "registry.example.test/org/app:latest".to_owned(),
            pinned.replace("org/app", "org/other"),
            pinned.replace(&"a".repeat(64), &"b".repeat(64)),
            "registry.example.test/org/app@sha256:invalid".to_owned(),
        ] {
            destination.spec.workload.image = image;
            assert!(verified_image_from_peer(&destination, &peer, 4 * GIB_BYTES).is_none());
        }
        destination.spec.workload.image = pinned.clone();
        peer.status
            .as_mut()
            .ok_or_else(|| anyhow::anyhow!("missing status"))?
            .resolved_image = Some(pinned.replace(&"a".repeat(64), &"b".repeat(64)));
        assert!(verified_image_from_peer(&destination, &peer, 4 * GIB_BYTES).is_none());
        Ok(())
    }

    #[test]
    fn task_iam_projects_a_bound_rotating_identity_and_oidc_does_not_change_pods()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut flash = service(TrafficMode::Forwarded);
        let options = || DeploymentOptions {
            workload_identity_endpoint: Some("https://cloud.example.test/"),
            ..Default::default()
        };
        let original = serde_json::to_value(desired_deployment(
            &flash,
            &owner(),
            "nginx:alpine",
            1_073_741_824,
            options(),
        )?)?;
        flash.spec.workload.exposure.authentication =
            Some(crate::domain::FlashOidcAuthentication {
                issuer_url: "https://identity.example.test/realms/test".into(),
                client_id: "web".into(),
                client_secret_ref: "oidc-secret".into(),
                scopes: vec!["openid".into()],
            });
        let authenticated = serde_json::to_value(desired_deployment(
            &flash,
            &owner(),
            "nginx:alpine",
            1_073_741_824,
            options(),
        )?)?;
        assert_eq!(
            original["spec"]["template"], authenticated["spec"]["template"],
            "load balancer authentication must not restart a workload"
        );
        let role = uuid::Uuid::from_u128(9);
        flash.spec.workload.task_role = Some(role);
        assert!(
            desired_deployment(
                &flash,
                &owner(),
                "nginx:alpine",
                1_073_741_824,
                DeploymentOptions::default()
            )
            .is_err()
        );
        let iam = serde_json::to_value(desired_deployment(
            &flash,
            &owner(),
            "nginx:alpine",
            1_073_741_824,
            options(),
        )?)?;
        let pod = &iam["spec"]["template"]["spec"];
        assert_eq!(pod["automountServiceAccountToken"], false);
        assert_eq!(
            iam["spec"]["template"]["metadata"]["annotations"]["iam.heterocloud.io/task-role"],
            role.to_string()
        );
        let volume = pod["volumes"]
            .as_array()
            .ok_or("volumes")?
            .iter()
            .find(|v| v["name"] == "heterocloud-workload-identity")
            .ok_or("identity volume")?;
        assert_eq!(
            volume["projected"]["sources"][0]["serviceAccountToken"]["audience"],
            "heterocloud-workload"
        );
        assert_eq!(
            volume["projected"]["sources"][0]["serviceAccountToken"]["expirationSeconds"],
            3600
        );
        let env = pod["containers"][0]["env"].as_array().ok_or("env")?;
        assert!(
            env.iter().any(|v| v["name"] == "HETEROCLOUD_ENDPOINT"
                && v["value"] == "https://cloud.example.test/")
        );
        assert!(
            env.iter()
                .any(|v| v["name"] == "HETEROCLOUD_WORKLOAD_TOKEN_FILE")
        );
        assert!(!env.iter().any(|v| v["name"] == "HETEROCLOUD_API_KEY"));
        Ok(())
    }

    #[test]
    fn explicit_stop_waits_for_all_pods_and_gpu_release_and_retains_image_cache()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut flash = service(TrafficMode::Forwarded);
        flash.spec.workload.stopped = true;
        flash.spec.desired_generation = 2;
        flash.status = Some(FlashServiceStatus {
            observed_generation: 1,
            phase: FlashServicePhase::Ready,
            ready_replicas: 1,
            desired_replicas: 1,
            resolved_image: Some("example/workspace@sha256:existing".into()),
            ..Default::default()
        });
        let terminating: Pod = serde_json::from_value(json!({
            "metadata": {"name": "workspace", "deletionTimestamp": "2026-10-05T00:00:00Z"},
            "status": {"phase": "Running"}
        }))?;
        let draining = super::explicit_stop_status(&flash, &[terminating], true);
        assert!(!draining.stopped);
        assert_eq!(draining.phase, FlashServicePhase::Provisioning);
        assert!(!super::explicit_stop_status(&flash, &[], false).stopped);
        let stopped = super::explicit_stop_status(&flash, &[], true);
        assert!(stopped.stopped);
        assert_eq!(stopped.phase, FlashServicePhase::Ready);
        assert_eq!(stopped.observed_generation, 2);
        assert_eq!(stopped.desired_replicas, 0);
        assert_eq!(stopped.ready_replicas, 0);
        assert!(!stopped.cold);
        assert_eq!(
            stopped.resolved_image,
            flash.status.as_ref().and_then(|s| s.resolved_image.clone())
        );
        Ok(())
    }

    #[test]
    fn vpc_attachment_does_not_inherit_organization_or_public_egress_grants()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut flash = service(TrafficMode::Forwarded);
        flash.spec.workload.exposure.kind = ExposureType::Internal;
        flash.spec.workload.network = Some(crate::vpc::FlashVpcAttachment {
            vpc_id: uuid::Uuid::from_u128(1),
            security_groups: vec!["default".into()],
            private_name: Some("child".into()),
        });
        let policy = serde_json::to_value(desired_network_policy_with_networks(
            &flash,
            &owner(),
            NetworkPolicyOptions {
                additional_protected_networks: &[],
                dns_networks: &[],
                secret_manager_networks: &[],
                vpc_guard_networks: &["10.203.0.7/32".parse()?],
                forwarded_ingress_networks: &[],
                activator_namespace: "heterocloud-flash",
                peer_services: &[],
                allow_activator: false,
            },
        )?)?;
        assert!(policy["spec"]["ingress"].is_null());
        let rules = policy["spec"]["egress"]
            .as_array()
            .ok_or("missing egress rules")?;
        assert_eq!(
            rules.len(),
            2,
            "only DNS and the configured node guard are allowed by the base policy"
        );
        assert_eq!(rules[1]["to"][0]["ipBlock"]["cidr"], "10.203.0.7/32");
        assert_eq!(rules[1]["ports"][0]["port"], 18083);
        let deployment = serde_json::to_value(desired_deployment(
            &flash,
            &owner(),
            "nginx:alpine",
            1_073_741_824,
            DeploymentOptions {
                helper_image: Some("example.invalid/flash:checked"),
                ..Default::default()
            },
        )?)?;
        assert_eq!(
            deployment["spec"]["template"]["metadata"]["labels"]["vpc.heterocloud.io/network"],
            uuid::Uuid::from_u128(1).to_string()
        );
        let init = &deployment["spec"]["template"]["spec"]["initContainers"][0];
        assert_eq!(init["name"], "flash-vpc-ready");
        assert_eq!(
            init["securityContext"]["capabilities"]["drop"],
            json!(["ALL"])
        );
        assert!(init["securityContext"].get("privileged").is_none());
        let svc = serde_json::to_value(desired_service(&flash, &owner())?)?;
        assert_eq!(svc["spec"]["type"], "ClusterIP");
        assert!(svc["spec"]["ports"][0].get("nodePort").is_none());
        Ok(())
    }

    #[test]
    fn weekly_meter_counts_ready_allocations_and_resets_on_monday() {
        const MONDAY: i64 = 4 * 24 * 60 * 60;
        const WEEK: i64 = 7 * 24 * 60 * 60;
        let mut flash = service(TrafficMode::Forwarded);
        flash.status = Some(FlashServiceStatus {
            ready_replicas: 2,
            weekly_usage: Some(FlashWeeklyUsage {
                week_started_at: MONDAY,
                cpu_millicore_seconds: 1_000,
                memory_mib_seconds: 2_000,
                gpu_seconds: 0,
                last_metered_at: MONDAY + 100,
                max_cpu_millicore_seconds: 10_000_000,
                max_memory_mib_seconds: 10_000_000,
                max_gpu_seconds: 10_000,
            }),
            ..FlashServiceStatus::default()
        });

        let usage = projected_weekly_usage(&flash, MONDAY + 130);
        assert_eq!(usage.cpu_millicore_seconds, 16_000);
        assert_eq!(usage.memory_mib_seconds, 9_680);
        assert_eq!(usage.gpu_seconds, 0);

        let reset = projected_weekly_usage(&flash, MONDAY + WEEK + 50);
        assert_eq!(reset.week_started_at, MONDAY + WEEK);
        assert_eq!(reset.cpu_millicore_seconds, 0);
        assert_eq!(reset.memory_mib_seconds, 0);
        assert_eq!(reset.gpu_seconds, 0);
    }

    #[test]
    fn weekly_meter_imports_legacy_gpu_counter_during_upgrade() {
        const MONDAY: i64 = 4 * 24 * 60 * 60;
        let mut flash = service(TrafficMode::Forwarded);
        flash.spec.workload.replicas = 1;
        flash.spec.workload.gpu_count = 1;
        flash.status = Some(FlashServiceStatus {
            ready_replicas: 1,
            gpu_weekly_usage: Some(FlashGpuWeeklyUsage {
                week_started_at: MONDAY,
                used_seconds: 25,
                last_metered_at: MONDAY + 100,
                limit_seconds: 100,
            }),
            ..FlashServiceStatus::default()
        });

        let usage = projected_weekly_usage(&flash, MONDAY + 110);
        assert_eq!(usage.cpu_millicore_seconds, 2_500);
        assert_eq!(usage.memory_mib_seconds, 1_280);
        assert_eq!(usage.gpu_seconds, 35);
    }

    #[test]
    fn service_status_patch_clears_gpu_scheduling() {
        let flash = service(TrafficMode::Forwarded);
        let patch = status_patch(&flash, &FlashServiceStatus::default());
        assert_eq!(patch["status"]["gpu_scheduling"], Value::Null);
        assert_eq!(patch["status"]["weekly_usage"], Value::Null);
    }

    #[test]
    fn changed_gpu_request_does_not_reuse_stale_status_assignment() {
        let assignment = FlashGpuAssignment {
            inventory_name: "gpu-old".into(),
            node_name: "node-old".into(),
            gpu_type: "old-type".into(),
            model: "Old GPU".into(),
            lease_expires_at: 200,
        };
        let mut job = FlashGpuJob::new(
            "flash-job",
            FlashGpuJobSpec {
                service_instance_id: "service".into(),
                service_generation: 2,
                subject_id: "user".into(),
                organization_id: "organization".into(),
                project_id: "project".into(),
                gpu_type: Some("new-type".into()),
                count: 1,
                quota_remaining_seconds: 100,
                queued_at: 10,
            },
        );
        job.status = Some(FlashGpuJobStatus {
            phase: FlashGpuJobPhase::Running,
            assignment: Some(assignment.clone()),
            ..FlashGpuJobStatus::default()
        });

        let stale = gpu_job_state(&job, false);
        assert_eq!(stale.phase, FlashGpuJobPhase::Queued);
        assert_eq!(stale.assignment, None);
        let current = gpu_job_state(&job, true);
        assert_eq!(current.phase, FlashGpuJobPhase::Running);
        assert_eq!(current.assignment, Some(assignment));
    }

    fn owner() -> OwnerReference {
        OwnerReference {
            api_version: "flash.heterocloud.io/v1alpha1".into(),
            block_owner_deletion: Some(true),
            controller: Some(true),
            kind: "FlashService".into(),
            name: "flash-test".into(),
            uid: "test-uid".into(),
        }
    }

    fn exposed_service(flash: &FlashService) -> Result<Service, Box<dyn std::error::Error>> {
        desired_service(flash, &owner())?
            .ok_or_else(|| std::io::Error::other("expected a Kubernetes Service").into())
    }

    #[test]
    fn secret_injection_uses_environment_and_service_identity_without_plaintext()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut flash = service(TrafficMode::Forwarded);
        flash
            .spec
            .workload
            .secret_env
            .insert("DATABASE_URL".into(), "database-url".into());
        let account = serde_json::to_value(desired_secret_service_account(&flash, &owner())?)?;
        assert_eq!(
            account["metadata"]["name"],
            "flash-00000000000000000000000000000001"
        );
        let deployment = serde_json::to_value(desired_deployment(
            &flash,
            &owner(),
            "example.invalid/udp@sha256:verified",
            10 * 1024 * 1024 * 1024 - 600,
            DeploymentOptions {
                image_entrypoint: &["/usr/local/bin/server".into()],
                image_cmd: &["--listen".into()],
                image_architecture: Some("amd64"),
                helper_image: Some("example.invalid/flash-helper@sha256:verified"),
                ..DeploymentOptions::default()
            },
        )?)?;
        assert_eq!(
            deployment["spec"]["template"]["spec"]["serviceAccountName"],
            account["metadata"]["name"]
        );
        assert_eq!(
            deployment["spec"]["template"]["spec"]["automountServiceAccountToken"],
            true
        );
        assert_eq!(
            deployment["spec"]["template"]["metadata"]["annotations"]["vault.hashicorp.com/agent-inject-secret-database-url"],
            "secret/data/flash/flash-00000000000000000000000000000001/database-url"
        );
        assert_eq!(
            deployment["spec"]["template"]["metadata"]["annotations"]["vault.hashicorp.com/agent-inject-perms-database-url"],
            "0400"
        );
        assert_eq!(
            deployment["spec"]["template"]["spec"]["containers"][0]["command"],
            json!(["/run/flash-helper/launcher"])
        );
        assert_eq!(
            deployment["spec"]["template"]["spec"]["containers"][0]["args"],
            json!([
                "--secret-env",
                "DATABASE_URL=database-url",
                "--",
                "/usr/local/bin/server",
                "--listen"
            ])
        );
        assert_eq!(
            deployment["spec"]["template"]["spec"]["nodeSelector"]["kubernetes.io/arch"],
            "amd64"
        );
        assert_eq!(
            deployment["spec"]["template"]["spec"]["initContainers"][0]["image"],
            "example.invalid/flash-helper@sha256:verified"
        );
        // Missing init-container limits make the effective Pod memory limit
        // unbounded even when the workload itself has a memory limit. The
        // sandbox kernel must remain inside the workload's declared budget.
        assert_eq!(
            deployment["spec"]["template"]["spec"]["initContainers"][0]["resources"]["limits"]["memory"],
            "64Mi"
        );
        assert_eq!(
            deployment["spec"]["template"]["metadata"]["annotations"]["vault.hashicorp.com/agent-pre-populate-only"],
            "true"
        );
        assert!(
            deployment["spec"]["template"]["spec"]["containers"][0]["env"]
                .as_array()
                .is_some_and(|entries| entries.iter().all(|entry| entry["name"] != "DATABASE_URL"))
        );
        assert!(!deployment.to_string().contains("secret-value-marker"));
        let network = "192.0.2.14/32".parse()?;
        let policy = serde_json::to_value(desired_network_policy_with_networks(
            &flash,
            &owner(),
            NetworkPolicyOptions {
                vpc_guard_networks: &[],
                additional_protected_networks: &[],
                dns_networks: &[],
                secret_manager_networks: &[network],
                forwarded_ingress_networks: &[],
                activator_namespace: "heterocloud-flash",
                peer_services: &[],
                allow_activator: false,
            },
        )?)?;
        assert!(policy["spec"]["egress"].as_array().is_some_and(|rules| {
            rules.iter().any(|rule| {
                rule["to"][0]["ipBlock"]["cidr"] == "192.0.2.14/32"
                    && rule["ports"][0]["port"] == 443
            })
        }));
        Ok(())
    }

    #[test]
    fn workload_is_forced_through_gvisor_and_keeps_udp() -> Result<(), Box<dyn std::error::Error>> {
        let value = serde_json::to_value(desired_deployment(
            &service(TrafficMode::Forwarded),
            &owner(),
            "example.invalid/udp@sha256:verified",
            10 * 1024 * 1024 * 1024 - 600,
            DeploymentOptions {
                registry_pull_secret: Some("heterocloud-registry-pull"),
                ..DeploymentOptions::default()
            },
        )?)?;
        assert_eq!(
            value.pointer("/spec/template/spec/runtimeClassName"),
            Some(&json!(RUNTIME_CLASS_NAME))
        );
        assert_eq!(value.pointer("/spec/template/spec/nodeSelector"), None);
        assert_eq!(
            value.pointer("/spec/strategy/rollingUpdate/maxSurge"),
            Some(&json!(1))
        );
        assert_eq!(
            value.pointer("/spec/template/metadata/labels/flash.heterocloud.io~1generation"),
            Some(&json!("1"))
        );
        assert_eq!(
            value.pointer("/spec/template/spec/containers/0/ports/0/protocol"),
            Some(&json!("UDP"))
        );
        assert_eq!(
            value.pointer("/spec/template/spec/hostNetwork"),
            None,
            "Flash must not bypass gVisor netstack"
        );
        assert_eq!(
            value.pointer(
                "/spec/template/spec/containers/0/securityContext/allowPrivilegeEscalation"
            ),
            Some(&json!(false))
        );
        assert_eq!(
            value.pointer("/spec/template/spec/containers/0/securityContext/capabilities/drop/0"),
            Some(&json!("NET_RAW"))
        );
        assert_eq!(
            value.pointer("/spec/template/spec/containers/0/securityContext/runAsNonRoot"),
            Some(&json!(false))
        );
        assert_eq!(
            value.pointer("/spec/template/spec/containers/0/securityContext/runAsUser"),
            Some(&json!(0))
        );
        assert_eq!(
            value.pointer("/spec/template/spec/containers/0/securityContext/runAsGroup"),
            Some(&json!(0))
        );
        assert_eq!(
            value.pointer("/spec/template/spec/securityContext/runAsNonRoot"),
            Some(&json!(false))
        );
        assert_eq!(
            value.pointer("/spec/template/spec/securityContext/runAsUser"),
            Some(&json!(0))
        );
        assert_eq!(
            value.pointer("/spec/template/spec/securityContext/runAsGroup"),
            Some(&json!(0))
        );
        assert_eq!(
            value.pointer("/spec/template/spec/securityContext/seccompProfile/type"),
            Some(&json!("RuntimeDefault"))
        );
        assert_eq!(
            value.pointer("/spec/template/spec/containers/0/resources/requests/ephemeral-storage"),
            Some(&json!((10_u64 * 1024 * 1024 * 1024 - 600).to_string()))
        );
        assert_eq!(
            value.pointer("/spec/template/spec/containers/0/resources/limits/ephemeral-storage"),
            Some(&json!((10_u64 * 1024 * 1024 * 1024 - 600).to_string()))
        );
        assert_eq!(
            value.pointer("/spec/template/spec/imagePullSecrets/0/name"),
            Some(&json!("heterocloud-registry-pull"))
        );
        assert_eq!(
            value.pointer("/spec/template/spec/containers/0/image"),
            Some(&json!("example.invalid/udp@sha256:verified"))
        );
        Ok(())
    }

    #[test]
    fn gpu_workload_requests_one_exclusive_gpu_on_a_ready_node()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut flash = service(TrafficMode::Forwarded);
        flash.spec.workload.replicas = 1;
        flash.spec.workload.gpu_type = Some("nvidia-geforce-gtx-1080-ti".into());
        let value = serde_json::to_value(desired_deployment(
            &flash,
            &owner(),
            "example.invalid/cuda@sha256:verified",
            1024,
            DeploymentOptions {
                gpu_assignment: Some(&FlashGpuAssignment {
                    inventory_name: "gpu-internal".into(),
                    node_name: "example-node-5".into(),
                    gpu_type: "nvidia-geforce-gtx-1080-ti".into(),
                    model: "NVIDIA GeForce GTX 1080 Ti".into(),
                    lease_expires_at: 100,
                }),
                ..DeploymentOptions::default()
            },
        )?)?;

        assert_eq!(
            value.pointer("/spec/template/spec/runtimeClassName"),
            Some(&json!(GPU_RUNTIME_CLASS_NAME))
        );
        assert_eq!(
            value.pointer(&format!(
                "/spec/template/spec/nodeSelector/{}",
                GPU_READY_LABEL.replace('/', "~1")
            )),
            Some(&json!("true"))
        );
        assert_eq!(
            value.pointer("/spec/template/spec/affinity/nodeAffinity/requiredDuringSchedulingIgnoredDuringExecution/nodeSelectorTerms/0/matchExpressions/0/values/0"),
            Some(&json!("example-node-5"))
        );
        assert_eq!(
            value.pointer("/spec/template/spec/affinity/nodeAffinity/requiredDuringSchedulingIgnoredDuringExecution/nodeSelectorTerms/0/matchExpressions/1/values/0"),
            Some(&json!("nvidia-geforce-gtx-1080-ti"))
        );
        for kind in ["requests", "limits"] {
            assert_eq!(
                value.pointer(&format!(
                    "/spec/template/spec/containers/0/resources/{kind}/{}",
                    GPU_RESOURCE_NAME.replace('/', "~1")
                )),
                Some(&json!("1"))
            );
        }
        assert_eq!(
            value.pointer("/spec/strategy/type"),
            Some(&json!("Recreate"))
        );
        assert!(value.pointer("/spec/strategy/rollingUpdate").is_none());
        Ok(())
    }

    #[test]
    fn multiple_endpoints_can_share_a_container_port() -> Result<(), Box<dyn std::error::Error>> {
        let mut flash = service(TrafficMode::Forwarded);
        flash.spec.workload.ports.push(FlashPort {
            name: "alternate-udp".into(),
            protocol: TransportProtocol::Udp,
            container_port: 7777,
            service_port: 30_001,
        });

        let deployment = serde_json::to_value(desired_deployment(
            &flash,
            &owner(),
            "example.invalid/udp@sha256:verified",
            1024,
            DeploymentOptions::default(),
        )?)?;
        let service = serde_json::to_value(exposed_service(&flash)?)?;

        assert_eq!(
            deployment.pointer("/spec/template/spec/containers/0/ports"),
            Some(&json!([{
                "name": "game-udp",
                "containerPort": 7777,
                "protocol": "UDP"
            }]))
        );
        assert_eq!(
            service.pointer("/spec/ports/0/targetPort"),
            Some(&json!(7777))
        );
        assert_eq!(
            service.pointer("/spec/ports/1/targetPort"),
            Some(&json!(7777))
        );
        Ok(())
    }

    #[test]
    fn persistent_home_and_rootfs_share_the_writable_disk_budget()
    -> Result<(), Box<dyn std::error::Error>> {
        let allocation = storage_allocation(10 * 1024 * 1024 * 1024, true, None, None)?;
        assert_eq!(allocation.rootfs_bytes, 1024 * 1024 * 1024);
        assert_eq!(allocation.persistent_bytes, 9 * 1024 * 1024 * 1024);
        let build_allocation = storage_allocation(29 * GIB_BYTES, true, Some(20), None)?;
        assert_eq!(build_allocation.rootfs_bytes, 20 * GIB_BYTES);
        assert_eq!(build_allocation.persistent_bytes, 9 * GIB_BYTES);
        assert!(storage_allocation(19 * GIB_BYTES, true, Some(20), None).is_err());

        let flash = service(TrafficMode::Forwarded);
        let claim = desired_persistent_volume_claim(
            &flash,
            &owner(),
            "longhorn-static",
            allocation.persistent_bytes,
        )?;
        let claim = serde_json::to_value(claim).map_err(anyhow::Error::from)?;
        assert_eq!(
            claim.pointer("/spec/accessModes/0"),
            Some(&json!("ReadWriteMany"))
        );
        assert_eq!(
            claim.pointer("/spec/storageClassName"),
            Some(&json!("longhorn-static"))
        );
        assert_eq!(
            claim.pointer("/spec/resources/requests/storage"),
            Some(&json!(allocation.persistent_bytes.to_string()))
        );

        let deployment = serde_json::to_value(desired_deployment(
            &flash,
            &owner(),
            "example.invalid/udp@sha256:verified",
            allocation.rootfs_bytes,
            DeploymentOptions {
                persistent_volume_claim: Some("flash-test-home"),
                ..DeploymentOptions::default()
            },
        )?)?;
        assert_eq!(
            deployment.pointer("/spec/template/spec/containers/0/volumeMounts/0/mountPath"),
            Some(&json!("/root"))
        );
        assert_eq!(
            deployment.pointer("/spec/template/spec/volumes/0/persistentVolumeClaim/claimName"),
            Some(&json!("flash-test-home"))
        );
        assert_eq!(
            deployment
                .pointer("/spec/template/spec/containers/0/resources/limits/ephemeral-storage"),
            Some(&json!(allocation.rootfs_bytes.to_string()))
        );
        Ok(())
    }

    #[test]
    fn image_update_retains_persistent_storage_and_uses_remaining_rootfs_budget()
    -> Result<(), Box<dyn std::error::Error>> {
        let requested = 4_623_292_749;
        let writable = 5_000_000_000;
        let allocation = storage_allocation_retaining(writable, true, None, None, requested)?;
        assert_eq!(allocation.persistent_bytes, requested);
        assert_eq!(
            allocation.rootfs_bytes + allocation.persistent_bytes,
            writable
        );
        assert!(allocation.rootfs_bytes >= super::MIN_ROOTFS_STORAGE_BYTES);
        assert!(matches!(
            storage_allocation_retaining(
                requested + super::MIN_ROOTFS_STORAGE_BYTES - 1,
                true,
                None,
                None,
                requested
            ),
            Err(super::ReconcileError::PersistentStorageExceedsBudget)
        ));
        assert!(matches!(
            storage_allocation_retaining(writable, true, Some(1), None, requested),
            Err(super::ReconcileError::PersistentStorageExceedsBudget)
        ));
        // Existing allocations are stable; a controller upgrade alone must not
        // change a live Deployment's rootfs limit and restart its container.
        let original = storage_allocation(30 * GIB_BYTES - 29_754_859, true, None, None)?;
        assert_eq!(
            storage_allocation_retaining(
                30 * GIB_BYTES - 29_754_859,
                true,
                None,
                None,
                original.persistent_bytes
            )?,
            original
        );
        Ok(())
    }

    #[test]
    fn storage_updates_keep_the_same_persistent_disk_and_validate_the_combined_budget()
    -> Result<(), Box<dyn std::error::Error>> {
        let existing = 26 * GIB_BYTES;
        // Raising rootfs without making room must preserve the running workload.
        assert!(matches!(
            storage_allocation_retaining(29 * GIB_BYTES, true, Some(10), None, existing),
            Err(super::ReconcileError::PersistentStorageExceedsBudget)
        ));
        let expanded =
            storage_allocation_retaining(39 * GIB_BYTES, true, Some(10), Some(27), existing)?;
        assert_eq!(expanded.rootfs_bytes, 10 * GIB_BYTES);
        assert_eq!(expanded.persistent_bytes, 27 * GIB_BYTES);
        assert!(matches!(
            storage_allocation_retaining(39 * GIB_BYTES, true, Some(10), Some(25), existing),
            Err(super::ReconcileError::PersistentStorageCannotShrink)
        ));
        assert!(storage_allocation(35 * GIB_BYTES, true, Some(10), Some(27)).is_err());
        assert!(matches!(
            storage_allocation(39 * GIB_BYTES, false, Some(10), Some(27)),
            Err(super::ReconcileError::PersistentStorageUnavailable)
        ));
        // Removing an explicit size resumes automatic allocation and keeps data.
        let automatic =
            storage_allocation_retaining(39 * GIB_BYTES, true, Some(10), None, 27 * GIB_BYTES)?;
        assert_eq!(automatic.persistent_bytes, 29 * GIB_BYTES);
        let smaller_rootfs =
            storage_allocation_retaining(39 * GIB_BYTES, true, Some(3), Some(27), 27 * GIB_BYTES)?;
        assert_eq!(smaller_rootfs.rootfs_bytes, 3 * GIB_BYTES);
        assert_eq!(smaller_rootfs.persistent_bytes, expanded.persistent_bytes);
        Ok(())
    }

    #[test]
    fn automatic_home_survives_csi_mib_rounding_without_exceeding_the_budget()
    -> Result<(), Box<dyn std::error::Error>> {
        let writable = 29 * GIB_BYTES + 123_456;
        let fresh = storage_allocation_retaining(writable, true, Some(20), None, 0)?;
        assert_eq!(fresh.rootfs_bytes, 20 * GIB_BYTES);
        assert_eq!(fresh.persistent_bytes, 9 * GIB_BYTES);
        let csi_request = fresh.persistent_bytes.div_ceil(super::MIB_BYTES) * super::MIB_BYTES;
        assert_eq!(
            storage_allocation_retaining(writable, true, Some(20), None, csi_request)?,
            fresh
        );
        assert!(fresh.rootfs_bytes + csi_request <= writable);
        let legacy = 9 * GIB_BYTES + 100_000;
        let retained = storage_allocation_retaining(writable, true, Some(20), None, legacy)?;
        assert_eq!(retained.persistent_bytes, legacy);
        assert_eq!(retained.rootfs_bytes, fresh.rootfs_bytes);
        assert!(retained.rootfs_bytes + retained.persistent_bytes <= writable);
        Ok(())
    }

    #[test]
    fn existing_claim_is_only_patched_for_growth_beyond_requested_and_actual_capacity()
    -> Result<(), Box<dyn std::error::Error>> {
        let claim = serde_json::from_value(json!({
            "spec": {"resources": {"requests": {"storage": "4623292749"}}},
            "status": {"capacity": {"storage": "4410Mi"}}
        }))?;
        let existing = claim_storage(&claim)?;
        assert_eq!(existing, (4_623_292_749, 4_624_220_160));
        assert!(!claim_needs_storage_update(Some(existing), existing.0));
        assert!(!claim_needs_storage_update(Some(existing), existing.0 - 1));
        assert!(!claim_needs_storage_update(Some(existing), existing.1));
        assert!(claim_needs_storage_update(Some(existing), existing.1 + 1));
        assert!(claim_needs_storage_update(None, existing.0));
        // A pending expansion must never be cancelled when capacity still lags.
        assert!(!claim_needs_storage_update(
            Some((6 * GIB_BYTES, 5 * GIB_BYTES)),
            5 * GIB_BYTES
        ));
        assert!(claim_storage(&Default::default()).is_err());
        Ok(())
    }

    #[test]
    fn disk_resize_waits_for_capacity_and_filesystem_completion()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut claim = serde_json::from_value(json!({
            "spec":{"resources":{"requests":{"storage":"3Gi"}}},
            "status":{"capacity":{"storage":"2Gi"}}
        }))?;
        assert!(persistent_resize_pending(
            Some(&claim),
            Some(claim_storage(&claim)?),
            3 * GIB_BYTES
        ));
        claim.status = Some(serde_json::from_value(
            json!({"capacity":{"storage":"3Gi"},"conditions":[{"type":"FileSystemResizePending","status":"True"}]}),
        )?);
        assert!(persistent_resize_pending(
            Some(&claim),
            Some(claim_storage(&claim)?),
            3 * GIB_BYTES
        ));
        claim.status = Some(serde_json::from_value(
            json!({"capacity":{"storage":"3Gi"}}),
        )?);
        assert!(!persistent_resize_pending(
            Some(&claim),
            Some(claim_storage(&claim)?),
            3 * GIB_BYTES
        ));
        assert!(persistent_resize_pending(None, None, 3 * GIB_BYTES));
        Ok(())
    }

    #[test]
    fn storage_quantities_preserve_exact_bytes_and_reject_invalid_capacities()
    -> Result<(), Box<dyn std::error::Error>> {
        for (quantity, bytes) in [
            ("4623292749", 4_623_292_749),
            ("4410Mi", 4_624_220_160),
            ("1.5Gi", 1_610_612_736),
            ("2G", 2_000_000_000),
            ("9007199254740993", 9_007_199_254_740_993),
            ("1e3", 1000),
            ("1E+3", 1000),
            ("1e-3", 1),
            ("1500m", 2),
            ("1n", 1),
            (".5", 1),
            ("+1.", 1),
            ("0", 0),
        ] {
            assert_eq!(storage_quantity_bytes(quantity)?, bytes, "{quantity}");
        }
        for invalid in [
            "",
            ".",
            "-1Gi",
            "1..2",
            "1GB",
            " 1Gi",
            "1Gi ",
            "1e9999",
            "9223372036854775808",
        ] {
            assert!(storage_quantity_bytes(invalid).is_err(), "{invalid}");
        }
        Ok(())
    }

    #[test]
    fn removing_secrets_resets_the_service_account_and_disables_token_mounts()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut flash = service(TrafficMode::Forwarded);
        flash
            .spec
            .workload
            .secret_env
            .insert("TOKEN".into(), "api-token".into());
        let render = |flash: &FlashService| -> Result<Value, Box<dyn std::error::Error>> {
            Ok(serde_json::to_value(desired_deployment(
                flash,
                &owner(),
                "example.invalid/workload@sha256:verified",
                GIB_BYTES,
                DeploymentOptions {
                    image_entrypoint: &["/usr/local/bin/server".into()],
                    image_architecture: Some("amd64"),
                    helper_image: Some("example.invalid/helper@sha256:verified"),
                    ..DeploymentOptions::default()
                },
            )?)?)
        };
        let with_secrets = render(&flash)?;
        for field in ["serviceAccountName", "serviceAccount"] {
            assert_eq!(
                with_secrets["spec"]["template"]["spec"][field],
                "flash-00000000000000000000000000000001"
            );
        }
        flash.spec.workload.secret_env.clear();
        let without_secrets = render(&flash)?;
        let pod = &without_secrets["spec"]["template"]["spec"];
        for field in ["serviceAccountName", "serviceAccount"] {
            assert_eq!(pod[field], "default");
        }
        assert_eq!(pod["automountServiceAccountToken"], false);
        assert!(pod["initContainers"].is_null());
        assert!(
            without_secrets
                .pointer("/spec/template/metadata/annotations/vault.hashicorp.com~1agent-inject")
                .is_none()
        );
        Ok(())
    }

    #[test]
    fn deployment_failures_without_pods_are_reported_and_clear_on_recovery()
    -> Result<(), Box<dyn std::error::Error>> {
        for (kind, condition_status, reason, message) in [
            (
                "ReplicaFailure",
                "True",
                "FailedCreate",
                "required service account not found",
            ),
            (
                "Progressing",
                "False",
                "ProgressDeadlineExceeded",
                "replica set timed out progressing",
            ),
        ] {
            let mut deployment: Deployment = serde_json::from_value(json!({
                "metadata": {"name": "flash-test", "generation": 7},
                "status": {
                    "observedGeneration": 6,
                    "conditions": [{"type": kind, "status": condition_status,
                        "reason": reason, "message": message}]
                }
            }))?;
            let mut status = FlashServiceStatus {
                desired_replicas: 1,
                ..FlashServiceStatus::default()
            };
            update_workload_status(&mut status, &[], &deployment, true, true);
            assert_eq!(status.phase, FlashServicePhase::Provisioning);
            if let Some(deployment_status) = deployment.status.as_mut() {
                deployment_status.observed_generation = Some(7);
            }
            assert_eq!(
                update_workload_status(&mut status, &[], &deployment, true, true),
                Action::requeue(Duration::from_secs(5))
            );
            assert_eq!(status.phase, FlashServicePhase::Error);
            assert!(
                status
                    .message
                    .as_deref()
                    .unwrap_or_default()
                    .contains(reason)
            );
            assert!(
                status
                    .message
                    .as_deref()
                    .unwrap_or_default()
                    .contains(message)
            );
            if let Some(status) = deployment.status.as_mut() {
                status.available_replicas = Some(1);
            }
            let pod: Pod = serde_json::from_value(json!({
                "metadata": {"name": "flash-test-ready"},
                "status": {"phase": "Running", "conditions": [{"type": "Ready", "status": "True"}]}
            }))?;
            assert_eq!(
                update_workload_status(&mut status, &[pod], &deployment, true, true),
                Action::await_change()
            );
            assert_eq!(status.phase, FlashServicePhase::Ready);
            assert_eq!(status.ready_replicas, 1);
            assert_eq!(status.message, None);
        }
        Ok(())
    }

    #[test]
    fn pending_pvc_recovers_without_a_user_update() -> Result<(), Box<dyn std::error::Error>> {
        let mut flash = service(TrafficMode::Forwarded);
        flash.spec.workload.replicas = 1;
        let original_spec = flash.spec.clone();
        let mut status = FlashServiceStatus {
            observed_generation: flash.spec.desired_generation,
            desired_replicas: 1,
            ..FlashServiceStatus::default()
        };
        let mut pod: Pod = serde_json::from_value(json!({
            "metadata": {"name": "flash-test-abc"},
            "status": {
                "phase": "Pending",
                "conditions": [{
                    "type": "PodScheduled", "status": "False", "reason": "Unschedulable",
                    "message": "0/3 nodes are available: pod has unbound immediate PersistentVolumeClaims."
                }]
            }
        }))?;
        for _ in 0..2 {
            assert_eq!(workload_failure_message(std::slice::from_ref(&pod)), None);
            assert_eq!(
                update_workload_status(
                    &mut status,
                    std::slice::from_ref(&pod),
                    &Deployment::default(),
                    true,
                    true
                ),
                Action::requeue(Duration::from_secs(5))
            );
            assert_eq!(status.phase, FlashServicePhase::Provisioning);
            assert_eq!(status.ready_replicas, 0);
            let message = status.message.as_deref().unwrap_or_default();
            assert!(message.contains("flash-test-abc"));
            assert!(message.contains("Unschedulable"));
            assert!(message.contains("unbound immediate PersistentVolumeClaims"));
        }

        // PVC binding and scheduling change only pod status, not the desired workload.
        pod.status = Some(serde_json::from_value(json!({
            "phase": "Pending",
            "conditions": [{"type": "PodScheduled", "status": "True"}]
        }))?);
        assert_eq!(
            update_workload_status(
                &mut status,
                std::slice::from_ref(&pod),
                &Deployment::default(),
                true,
                true
            ),
            Action::requeue(Duration::from_secs(5))
        );
        assert_eq!(status.phase, FlashServicePhase::Provisioning);
        assert!(
            !status
                .message
                .as_deref()
                .unwrap_or_default()
                .contains("Unschedulable")
        );

        pod.status = Some(serde_json::from_value(json!({
            "phase": "Running",
            "conditions": [
                {"type": "PodScheduled", "status": "True"},
                {"type": "Ready", "status": "True"}
            ]
        }))?);
        assert_eq!(
            update_workload_status(
                &mut status,
                std::slice::from_ref(&pod),
                &Deployment::default(),
                false,
                true
            ),
            Action::requeue(Duration::from_secs(5))
        );
        assert_eq!(status.phase, FlashServicePhase::Provisioning);
        assert_eq!(
            update_workload_status(&mut status, &[pod], &Deployment::default(), true, true),
            Action::await_change()
        );
        assert_eq!(status.phase, FlashServicePhase::Ready);
        assert_eq!(status.ready_replicas, 1);
        assert_eq!(status.message, None);
        assert_eq!(status.observed_generation, original_spec.desired_generation);
        assert_eq!(flash.spec, original_spec);
        Ok(())
    }

    #[test]
    fn scheduling_delays_remain_provisioning() -> Result<(), Box<dyn std::error::Error>> {
        for conditions in [
            json!([]),
            json!([{"type": "PodScheduled", "status": "False"}]),
            json!([{
                "type": "PodScheduled", "status": "False", "reason": "Unschedulable",
                "message": "0/3 nodes are available: insufficient cpu"
            }]),
            json!([{"type": "PodScheduled", "status": "False", "reason": "SchedulingGated"}]),
        ] {
            let pod: Pod = serde_json::from_value(json!({
                "metadata": {"name": "flash-pending"},
                "status": {"phase": "Pending", "conditions": conditions}
            }))?;
            let mut status = FlashServiceStatus {
                desired_replicas: 1,
                ..FlashServiceStatus::default()
            };
            assert_eq!(
                update_workload_status(&mut status, &[pod], &Deployment::default(), true, false),
                Action::requeue(Duration::from_secs(5))
            );
            assert_eq!(status.phase, FlashServicePhase::Provisioning);
            assert!(
                status
                    .message
                    .as_deref()
                    .unwrap_or_default()
                    .starts_with("waiting for")
            );
        }
        Ok(())
    }

    #[test]
    fn permanent_errors_take_precedence_over_scheduling_delays()
    -> Result<(), Box<dyn std::error::Error>> {
        let pending: Pod = serde_json::from_value(json!({
            "metadata": {"name": "flash-pending"},
            "status": {"conditions": [{
                "type": "PodScheduled", "status": "False", "reason": "Unschedulable",
                "message": "unbound immediate PersistentVolumeClaims"
            }]}
        }))?;
        for state in [
            json!({"waiting": {"reason": "CreateContainerConfigError"}}),
            json!({"waiting": {"reason": "CrashLoopBackOff"}}),
            json!({"waiting": {"reason": "ErrImagePull"}}),
            json!({"waiting": {"reason": "ImagePullBackOff"}}),
            json!({"waiting": {"reason": "InvalidImageName"}}),
            json!({"waiting": {"reason": "RunContainerError"}}),
            json!({"terminated": {"exitCode": 1, "reason": "Error"}}),
            json!({"terminated": {"exitCode": 0, "reason": "Completed"}}),
        ] {
            let failed: Pod = serde_json::from_value(json!({
                "metadata": {"name": "flash-failed"},
                "status": {"containerStatuses": [{
                    "name": "workload", "image": "example.invalid/test:v1", "imageID": "",
                    "ready": false, "restartCount": 0, "state": state
                }]}
            }))?;
            let mut status = FlashServiceStatus {
                desired_replicas: 2,
                ..FlashServiceStatus::default()
            };
            assert_eq!(
                update_workload_status(
                    &mut status,
                    &[pending.clone(), failed],
                    &Deployment::default(),
                    true,
                    false
                ),
                Action::requeue(Duration::from_secs(5))
            );
            assert_eq!(status.phase, FlashServicePhase::Error);
            assert!(
                status
                    .message
                    .as_deref()
                    .unwrap_or_default()
                    .contains("flash-failed")
            );
        }
        Ok(())
    }

    #[test]
    fn reports_terminal_container_startup_failures() -> Result<(), Box<dyn std::error::Error>> {
        let pod: Pod = serde_json::from_value(json!({
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": {"name": "flash-test-abc"},
            "status": {
                "containerStatuses": [{
                    "name": "workload",
                    "image": "example.invalid/test:v1",
                    "imageID": "",
                    "ready": false,
                    "restartCount": 0,
                    "started": false,
                    "state": {
                        "waiting": {
                            "reason": "CreateContainerConfigError",
                            "message": "image configuration is incompatible"
                        }
                    }
                }]
            }
        }))?;
        let Some(message) = workload_failure_message(&[pod]) else {
            return Err(std::io::Error::other("missing startup failure").into());
        };
        assert!(message.contains("CreateContainerConfigError"));
        assert!(message.contains("image configuration is incompatible"));
        Ok(())
    }

    #[test]
    fn trusted_admin_volume_is_mounted_without_exposing_its_credentials()
    -> Result<(), Box<dyn std::error::Error>> {
        let mount = AdminVolumeMount {
            name: "syouyu-workspace".into(),
            claim_name: "escape-syouyu-workspace".into(),
            mount_path: "/root/syouyu".into(),
            read_only: false,
        };
        let mut configured = BTreeMap::new();
        configured.insert(
            "00000000-0000-0000-0000-000000000001".into(),
            vec![mount.clone()],
        );
        validate_admin_volume_mounts(&configured)?;

        let deployment = serde_json::to_value(desired_deployment(
            &service(TrafficMode::Forwarded),
            &owner(),
            "example.invalid/udp@sha256:verified",
            1024,
            DeploymentOptions {
                persistent_volume_claim: Some("flash-test-home"),
                admin_volume_mounts: &[mount],
                ..DeploymentOptions::default()
            },
        )?)?;
        assert_eq!(
            deployment.pointer("/spec/template/spec/containers/0/volumeMounts/1"),
            Some(&json!({
                "name": "syouyu-workspace",
                "mountPath": "/root/syouyu",
                "readOnly": false
            }))
        );
        assert_eq!(
            deployment.pointer("/spec/template/spec/volumes/1"),
            Some(&json!({
                "name": "syouyu-workspace",
                "persistentVolumeClaim": {"claimName": "escape-syouyu-workspace"}
            }))
        );
        assert_eq!(
            deployment.pointer("/spec/template/spec/containers/0/env"),
            Some(&json!([]))
        );
        Ok(())
    }

    #[test]
    fn ignores_transient_container_creation() -> Result<(), Box<dyn std::error::Error>> {
        let pod: Pod = serde_json::from_value(json!({
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": {"name": "flash-test-abc"},
            "status": {
                "containerStatuses": [{
                    "name": "workload",
                    "image": "example.invalid/test:v1",
                    "imageID": "",
                    "ready": false,
                    "restartCount": 0,
                    "started": false,
                    "state": {"waiting": {"reason": "ContainerCreating"}}
                }]
            }
        }))?;
        assert_eq!(workload_failure_message(&[pod]), None);
        Ok(())
    }

    #[test]
    fn reports_images_whose_default_process_exits() -> Result<(), Box<dyn std::error::Error>> {
        let pod: Pod = serde_json::from_value(json!({
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": {"name": "flash-test-abc"},
            "status": {
                "containerStatuses": [{
                    "name": "workload",
                    "image": "ubuntu:22.04",
                    "imageID": "example",
                    "ready": false,
                    "restartCount": 1,
                    "started": false,
                    "state": {"waiting": {"reason": "CrashLoopBackOff"}},
                    "lastState": {
                        "terminated": {
                            "containerID": "containerd://example",
                            "exitCode": 0,
                            "finishedAt": "2026-08-21T00:00:01Z",
                            "reason": "Completed",
                            "startedAt": "2026-08-21T00:00:00Z"
                        }
                    }
                }]
            }
        }))?;
        let Some(message) = workload_failure_message(&[pod]) else {
            return Err(std::io::Error::other("missing process exit failure").into());
        };
        assert!(message.contains("configure a long-running command"));
        Ok(())
    }

    #[test]
    fn reports_a_recovered_oom_without_marking_the_running_pod_failed()
    -> Result<(), Box<dyn std::error::Error>> {
        let pod: Pod = serde_json::from_value(json!({
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": {"name": "flash-test-abc"},
            "status": {
                "phase": "Running",
                "conditions": [{"type": "Ready", "status": "True"}],
                "containerStatuses": [{
                    "name": "workload",
                    "image": "ubuntu:24.04",
                    "imageID": "example",
                    "ready": true,
                    "restartCount": 1,
                    "started": true,
                    "state": {"running": {"startedAt": "2026-09-01T22:29:36Z"}},
                    "lastState": {
                        "terminated": {
                            "containerID": "containerd://example",
                            "exitCode": 128,
                            "finishedAt": "2026-09-01T22:29:16Z",
                            "reason": "OOMKilled",
                            "startedAt": "2026-09-01T03:30:22Z"
                        }
                    }
                }]
            }
        }))?;
        assert_eq!(workload_failure_message(std::slice::from_ref(&pod)), None);
        let warning = workload_restart_message(&[pod])
            .ok_or_else(|| std::io::Error::other("missing restart warning"))?;
        assert!(warning.contains("OOMKilled"));
        assert!(warning.contains("restart 1"));
        Ok(())
    }

    fn peer_policy(
        local: &FlashService,
        peer: &FlashService,
    ) -> Result<Value, Box<dyn std::error::Error>> {
        let policy = desired_network_policy_with_networks(
            local,
            &owner(),
            NetworkPolicyOptions {
                additional_protected_networks: &["203.0.113.0/24".parse()?],
                dns_networks: &[],
                secret_manager_networks: &[],
                vpc_guard_networks: &["10.250.0.2/32".parse()?],
                forwarded_ingress_networks: &[],
                activator_namespace: "heterocloud-flash",
                allow_activator: false,
                peer_services: &[std::sync::Arc::new(peer.clone())],
            },
        )?;
        Ok(serde_json::to_value(policy)?["spec"].clone())
    }

    #[test]
    fn public_peers_use_mutual_service_ids_and_only_declared_container_ports()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut target = service(TrafficMode::Direct);
        let mut source = service(TrafficMode::Forwarded);
        source.spec.service_instance_id = "00000000-0000-0000-0000-000000000009".into();
        source.spec.workload.exposure.kind = ExposureType::Internal;
        source.spec.workload.ports.clear();
        source.spec.workload.network = Some(serde_json::from_value(json!({
            "vpc_id":"00000000-0000-0000-0000-000000000007","security_groups":["workspaces"]
        }))?);
        target.spec.workload.ports[0].service_port = 30000;
        target.spec.workload.ports[0].container_port = 17777;
        let original = peer_policy(&source, &target)?;
        let original_target = peer_policy(&target, &source)?;
        source.spec.workload.public_peers = Some(serde_json::from_value(
            json!({"egress":{"mode":"selected","service_ids":[target.spec.service_instance_id]}}),
        )?);
        assert_eq!(original, peer_policy(&source, &target)?);
        target.spec.workload.public_peers = Some(serde_json::from_value(
            json!({"ingress":{"mode":"same_organization"}}),
        )?);
        let from = peer_policy(&source, &target)?;
        let to = peer_policy(&target, &source)?;
        let outgoing = from["egress"]
            .as_array()
            .and_then(|rules| rules.last())
            .ok_or("no egress")?;
        let incoming = to["ingress"]
            .as_array()
            .and_then(|rules| rules.last())
            .ok_or("no ingress")?;
        let ports = json!([{"port":17777,"protocol":"UDP"}]);
        assert_eq!(outgoing["ports"], ports);
        assert_eq!(incoming["ports"], ports);
        assert_eq!(
            outgoing["to"][0]["podSelector"]["matchLabels"]["flash.heterocloud.io/instance"],
            target.spec.service_instance_id
        );
        assert_eq!(
            incoming["from"][0]["podSelector"]["matchLabels"]["flash.heterocloud.io/instance"],
            source.spec.service_instance_id
        );
        assert_eq!(from["ingress"], original["ingress"]);
        assert_eq!(to["egress"], original_target["egress"]);
        assert_eq!(to["ingress"][0], original_target["ingress"][0]);

        target.spec.organization_id = "00000000-0000-0000-0000-000000000008".into();
        assert_eq!(original, peer_policy(&source, &target)?);
        target.spec.workload.public_peers =
            Some(serde_json::from_value(json!({"ingress":{"mode":"all"}}))?);
        assert_ne!(original, peer_policy(&source, &target)?);
        target.spec.service_instance_id = "00000000-0000-0000-0000-000000000006".into();
        assert_eq!(original, peer_policy(&source, &target)?);
        source.spec.workload.public_peers = None;
        assert_eq!(original, peer_policy(&source, &target)?);
        Ok(())
    }

    #[test]
    fn public_peers_exclude_web_internal_empty_and_inactive_targets()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut target = service(TrafficMode::Forwarded);
        let mut source = target.clone();
        source.spec.service_instance_id = "00000000-0000-0000-0000-000000000009".into();
        let original = peer_policy(&source, &target)?;
        source.spec.workload.public_peers =
            Some(serde_json::from_value(json!({"egress":{"mode":"all"}}))?);
        target.spec.workload.public_peers =
            Some(serde_json::from_value(json!({"ingress":{"mode":"all"}}))?);
        assert_ne!(original, peer_policy(&source, &target)?);
        target.spec.workload.stopped = true;
        assert_eq!(original, peer_policy(&source, &target)?);
        target.spec.workload.stopped = false;
        target.spec.workload.exposure.endpoint_mode = crate::domain::EndpointMode::Web;
        assert_eq!(original, peer_policy(&source, &target)?);
        target.spec.workload.exposure.endpoint_mode = crate::domain::EndpointMode::Ip;
        target.spec.workload.exposure.kind = ExposureType::Internal;
        assert_eq!(original, peer_policy(&source, &target)?);
        target.spec.workload.exposure.kind = ExposureType::Public;
        target.spec.workload.ports.clear();
        assert_eq!(original, peer_policy(&source, &target)?);
        Ok(())
    }

    #[test]
    fn public_service_uses_heteronetwork_forwarding_policy()
    -> Result<(), Box<dyn std::error::Error>> {
        let value = serde_json::to_value(exposed_service(&service(TrafficMode::Forwarded))?)?;
        assert_eq!(
            value.pointer("/spec/loadBalancerClass"),
            Some(&json!(LOAD_BALANCER_CLASS))
        );
        assert_eq!(
            value.pointer("/spec/externalTrafficPolicy"),
            Some(&json!("Cluster"))
        );
        assert_eq!(
            value.pointer("/spec/allocateLoadBalancerNodePorts"),
            Some(&json!(false))
        );
        assert_eq!(
            value.pointer("/metadata/annotations/networking.heteronetwork.io~1traffic-mode"),
            Some(&json!("forwarded"))
        );
        Ok(())
    }

    #[test]
    fn domain_service_annotations_status_and_isolation() -> Result<(), Box<dyn std::error::Error>> {
        let mut flash = service(TrafficMode::Forwarded);
        flash.spec.workload.exposure.allowed_source_cidrs = vec!["192.0.2.0/24".into()];
        flash.spec.workload.exposure.denied_source_cidrs = vec!["192.0.2.128/25".into()];
        let ip_service = exposed_service(&flash)?;
        let policy = desired_network_policy(&flash, &owner())?;
        flash.spec.workload.exposure.endpoint_mode = crate::domain::EndpointMode::LoadBalancer;
        assert!(super::public_hostname(&flash, None).is_err());
        for invalid in [
            "https://example.com",
            "*.example.com",
            "example.com.",
            "example.com:443",
            "127.0.0.1",
            "UPPER.example",
            "bad..example",
        ] {
            assert!(super::public_hostname(&flash, Some(invalid)).is_err());
        }
        let hostname = super::public_hostname(&flash, Some("flash.heterocloud.example.com"))?
            .ok_or("missing hostname")?;
        assert_eq!(
            hostname,
            format!(
                "f-{}.flash.heterocloud.example.com",
                flash.spec.service_instance_id
            )
        );
        flash.spec.display_name = "tenant-controlled-name".into();
        assert_eq!(
            super::public_hostname(&flash, Some("flash.heterocloud.example.com"))?,
            Some(hostname.clone())
        );
        let mut lb = super::desired_service_with_hostname(&flash, &owner(), Some(&hostname))?
            .ok_or("missing service")?;
        assert_eq!(lb.spec, ip_service.spec);
        assert_eq!(desired_network_policy(&flash, &owner())?, policy);
        let annotations = lb
            .metadata
            .annotations
            .as_ref()
            .ok_or("missing annotations")?;
        assert_eq!(annotations.get(super::DNS_HOSTNAME), Some(&hostname));
        assert_eq!(
            annotations
                .get("external-dns.alpha.kubernetes.io/ttl")
                .map(String::as_str),
            Some("60")
        );
        assert_eq!(
            annotations
                .get("external-dns.alpha.kubernetes.io/cloudflare-proxied")
                .map(String::as_str),
            Some("false")
        );
        assert_eq!(
            lb.metadata
                .labels
                .as_ref()
                .and_then(|labels| labels.get(super::DNS_PUBLISH_LABEL))
                .map(String::as_str),
            Some("true")
        );
        assert!(super::service_endpoints(&flash, &lb, Some(&hostname)).is_empty());
        lb.status = Some(serde_json::from_value(
            json!({"loadBalancer": {"ingress": [{"ip": "192.0.2.1"}, {"ip": "192.0.2.2"}]}}),
        )?);
        let endpoints = super::service_endpoints(&flash, &lb, Some(&hostname));
        assert_eq!(endpoints.len(), 1);
        assert_eq!(endpoints[0].host, hostname);
        assert_eq!(endpoints[0].port, 7777);
        assert_eq!(endpoints[0].protocol, TransportProtocol::Udp);
        assert!(super::service_endpoints(&flash, &lb, None).is_empty());
        flash.spec.workload.exposure.endpoint_mode = crate::domain::EndpointMode::Ip;
        let fixed = exposed_service(&flash)?;
        assert!(
            !fixed
                .metadata
                .labels
                .ok_or("missing labels")?
                .contains_key(super::DNS_PUBLISH_LABEL)
        );
        assert!(
            !fixed
                .metadata
                .annotations
                .ok_or("missing annotations")?
                .keys()
                .any(|key| key.starts_with("external-dns."))
        );
        Ok(())
    }

    #[test]
    fn idle_update_keeps_sleeping_but_activity_and_initial_validation_wake_it() {
        let mut flash = service(TrafficMode::Forwarded);
        flash.spec.workload.autoscaling = Some(crate::domain::FlashAutoscaling {
            min_replicas: 0,
            max_replicas: 1,
            target_cpu_utilization_percent: Some(80),
            target_memory_utilization_percent: None,
            idle_timeout_seconds: 60,
        });
        flash.spec.desired_generation = 2;
        flash.metadata.annotations = Some(BTreeMap::from([(
            super::LAST_ACTIVITY_ANNOTATION.into(),
            "100".into(),
        )]));
        flash.status = Some(FlashServiceStatus {
            phase: FlashServicePhase::Ready,
            observed_generation: 1,
            cold: true,
            desired_replicas: 0,
            ..FlashServiceStatus::default()
        });
        assert!(super::should_scale_to_zero(&flash, 200));
        assert!(!super::should_scale_to_zero(&flash, 110));
        if let Some(status) = flash.status.as_mut() {
            status.cold = false;
            status.desired_replicas = 1;
        }
        assert!(!super::should_scale_to_zero(&flash, 200));
        flash.status = None;
        assert!(!super::should_scale_to_zero(&flash, 200));
    }

    #[test]
    fn hpa_independent_resource_metrics() -> Result<(), Box<dyn std::error::Error>> {
        for (cpu, memory, names) in [
            (Some(60), None, vec!["cpu"]),
            (None, Some(80), vec!["memory"]),
            (Some(60), Some(80), vec!["cpu", "memory"]),
        ] {
            let mut flash = service(TrafficMode::Forwarded);
            flash.spec.workload.autoscaling = Some(crate::domain::FlashAutoscaling {
                min_replicas: 2,
                max_replicas: 10,
                target_cpu_utilization_percent: cpu,
                target_memory_utilization_percent: memory,
                idle_timeout_seconds: crate::domain::DEFAULT_IDLE_TIMEOUT_SECONDS,
            });
            let hpa = serde_json::to_value(
                super::desired_autoscaler(&flash, &owner(), false)?.ok_or("missing HPA")?,
            )?;
            assert_eq!(hpa["apiVersion"], "autoscaling/v2");
            assert_eq!(hpa["spec"]["minReplicas"], 2);
            assert_eq!(hpa["spec"]["maxReplicas"], 10);
            assert_eq!(
                hpa["spec"]["behavior"]["scaleDown"]["stabilizationWindowSeconds"],
                300
            );
            let metrics = hpa["spec"]["metrics"].as_array().ok_or("missing metrics")?;
            assert_eq!(metrics.len(), names.len());
            for (metric, name) in metrics.iter().zip(names) {
                assert_eq!(metric["resource"]["name"], name);
                assert_eq!(metric["resource"]["target"]["type"], "Utilization");
            }
        }
        assert!(
            super::desired_autoscaler(&service(TrafficMode::Forwarded), &owner(), false)?.is_none()
        );
        Ok(())
    }

    #[test]
    fn initial_create_ownership_migrates_without_changing_other_managers()
    -> Result<(), Box<dyn std::error::Error>> {
        let legacy = json!({
            "manager": super::FIELD_MANAGER, "operation": "Update",
            "apiVersion": "apps/v1", "fieldsType": "FieldsV1",
            "fieldsV1": {"f:spec": {"f:replicas": {}, "f:template": {
                "f:metadata": {"f:annotations": {"f:vault.hashicorp.com/agent-inject": {}}},
                "f:spec": {"f:initContainers": {"k:{\"name\":\"flash-secret-launcher\"}": {".": {}, "f:image": {}}}}
            }}}
        });
        let apply = json!({
            "manager": super::FIELD_MANAGER, "operation": "Apply",
            "apiVersion": "apps/v1", "fieldsType": "FieldsV1",
            "fieldsV1": {"f:spec": {"f:template": {"f:spec": {
                "f:containers": {"k:{\"name\":\"workload\"}": {".": {}, "f:image": {}}}
            }}}}
        });
        let replicas = json!({
            "manager": super::REPLICAS_MANAGER, "operation": "Apply",
            "apiVersion": "apps/v1", "fieldsType": "FieldsV1",
            "fieldsV1": {"f:spec": {"f:replicas": {}}}
        });
        let external = json!({
            "manager": "other-controller", "operation": "Update",
            "apiVersion": "apps/v1", "fieldsType": "FieldsV1",
            "fieldsV1": {"f:spec": {"f:template": {"f:metadata": {
                "f:annotations": {"f:other.example/setting": {}}
            }}}}
        });
        let status = json!({
            "manager": super::FIELD_MANAGER, "operation": "Update", "subresource": "status",
            "apiVersion": "apps/v1", "fieldsType": "FieldsV1",
            "fieldsV1": {"f:status": {"f:readyReplicas": {}}}
        });
        let mut deployment: Deployment = serde_json::from_value(json!({
            "metadata": {"name": "test", "managedFields": [legacy, apply, replicas, external, status]}
        }))?;
        let migrated = super::migrated_deployment_fields(&deployment).ok_or("missing migration")?;
        assert_eq!(migrated.len(), 4);
        let fields = serde_json::to_value(&migrated[0])?;
        assert_eq!(fields["operation"], "Apply");
        assert!(
            fields
                .pointer("/fieldsV1/f:spec/f:template/f:spec/f:initContainers")
                .is_some()
        );
        assert!(
            fields
                .pointer("/fieldsV1/f:spec/f:template/f:spec/f:containers")
                .is_some()
        );
        assert!(fields.pointer("/fieldsV1/f:spec/f:template/f:metadata/f:annotations/f:vault.hashicorp.com~1agent-inject").is_some());
        assert_eq!(serde_json::to_value(&migrated[1])?, replicas);
        assert_eq!(serde_json::to_value(&migrated[2])?, external);
        assert_eq!(serde_json::to_value(&migrated[3])?, status);
        deployment.metadata.managed_fields = Some(migrated);
        assert!(super::migrated_deployment_fields(&deployment).is_none());
        deployment.metadata.managed_fields = Some(vec![serde_json::from_value(legacy.clone())?]);
        let first_apply =
            super::migrated_deployment_fields(&deployment).ok_or("missing initial migration")?;
        assert_eq!(first_apply.len(), 1);
        let first_apply = serde_json::to_value(&first_apply[0])?;
        assert_eq!(first_apply["operation"], "Apply");
        assert_eq!(first_apply["fieldsV1"], legacy["fieldsV1"]);
        Ok(())
    }

    #[tokio::test]
    async fn scaling_handoff_and_fixed_transitions() -> Result<(), Box<dyn std::error::Error>> {
        use kube::{Client, client::Body};
        use std::sync::{Arc, Mutex};
        let mut flash = service(TrafficMode::Forwarded);
        let deployment = desired_deployment(
            &flash,
            &owner(),
            "example.invalid/test@sha256:verified",
            1024,
            DeploymentOptions::default(),
        )?;
        let mut live = serde_json::to_value(&deployment)?;
        live["metadata"]["resourceVersion"] = json!("1");
        live["metadata"]["managedFields"] = json!([{
            "manager": super::FIELD_MANAGER, "fieldsV1": {"f:spec": {"f:replicas": {}}}
        }]);
        // A request-level fake verifies ordering/payloads, not Kubernetes' SSA implementation.
        let state = Arc::new(Mutex::new((live, None::<Value>, Vec::<String>::new())));
        let server_state = state.clone();
        let client = Client::new(
            tower::service_fn(move |request: http::Request<Body>| {
                let state = server_state.clone();
                async move {
                    let method = request.method().clone();
                    let uri = request.uri().to_string();
                    let body = request.into_body().collect_bytes().await?;
                    let mut state = state
                        .lock()
                        .map_err(|_| std::io::Error::other("poisoned state"))?;
                    let hpa = uri.contains("horizontalpodautoscalers");
                    let mut code = 200;
                    let result = match method {
                    http::Method::GET if hpa => state.1.clone().unwrap_or_else(|| {
                        code = 404;
                        json!({"apiVersion": "v1", "kind": "Status", "status": "Failure", "reason": "NotFound", "message": "absent", "code": 404})
                    }),
                    http::Method::GET => state.0.clone(),
                    http::Method::DELETE => {
                        assert!(hpa);
                        state.2.push("delete-hpa".into());
                        state.1 = None;
                        json!({"apiVersion": "v1", "kind": "Status", "status": "Success"})
                    },
                    http::Method::PATCH => {
                        let patch: Value = serde_json::from_slice(&body)?;
                        if hpa {
                            state.2.push("apply-hpa".into());
                            state.1 = Some(patch.clone());
                            patch
                        } else {
                            assert_eq!(patch["metadata"]["resourceVersion"], state.0["metadata"]["resourceVersion"]);
                            if uri.contains(super::REPLICAS_MANAGER) {
                                state.2.push(format!("replicas:{}", patch["spec"]["replicas"]));
                                state.0["spec"]["replicas"] = patch["spec"]["replicas"].clone();
                            } else {
                                assert!(patch["spec"].get("replicas").is_none());
                                state.2.push("apply-workload-without-replicas".into());
                                state.0["metadata"]["managedFields"] = json!([]);
                            }
                            let revision = state.0["metadata"]["resourceVersion"].as_str().ok_or("missing revision")?.parse::<u32>()? + 1;
                            state.0["metadata"]["resourceVersion"] = json!(revision.to_string());
                            state.0.clone()
                        }
                    },
                    _ => return Err("unexpected request".into()),
                };
                    Ok::<_, Box<dyn std::error::Error + Send + Sync>>(
                        http::Response::builder()
                            .status(code)
                            .body(Body::from(serde_json::to_vec(&result)?))?,
                    )
                }
            }),
            "test",
        );
        let scaling = crate::domain::FlashAutoscaling {
            min_replicas: 2,
            max_replicas: 10,
            target_cpu_utilization_percent: Some(60),
            target_memory_utilization_percent: None,
            idle_timeout_seconds: crate::domain::DEFAULT_IDLE_TIMEOUT_SECONDS,
        };
        flash.spec.workload.autoscaling = Some(scaling.clone());
        super::reconcile_scaling(&client, "test", &flash, &owner(), deployment.clone(), false)
            .await?;
        {
            let mut state = state.lock().map_err(|_| "poisoned state")?;
            assert_eq!(
                state.2,
                ["replicas:3", "apply-workload-without-replicas", "apply-hpa"]
            );
            state.2.clear();
            state.0["spec"]["replicas"] = json!(7);
        }
        let applied =
            super::reconcile_scaling(&client, "test", &flash, &owner(), deployment.clone(), false)
                .await?;
        assert_eq!(applied.spec.and_then(|spec| spec.replicas), Some(7));
        {
            let mut state = state.lock().map_err(|_| "poisoned state")?;
            assert_eq!(state.2, ["apply-workload-without-replicas", "apply-hpa"]);
            state.2.clear();
        }
        flash.spec.workload.autoscaling = None;
        super::reconcile_scaling(&client, "test", &flash, &owner(), deployment.clone(), false)
            .await?;
        {
            let mut state = state.lock().map_err(|_| "poisoned state")?;
            assert_eq!(
                state.2,
                [
                    "delete-hpa",
                    "replicas:3",
                    "apply-workload-without-replicas"
                ]
            );
            state.2.clear();
        }
        flash.spec.workload.autoscaling = Some(scaling);
        super::reconcile_scaling(&client, "test", &flash, &owner(), deployment, false).await?;
        assert_eq!(
            state.lock().map_err(|_| "poisoned state")?.2,
            ["apply-workload-without-replicas", "apply-hpa"]
        );
        Ok(())
    }

    #[test]
    fn web_service_route_status_and_proxy_isolation() -> Result<(), Box<dyn std::error::Error>> {
        use super::*;
        let mut flash = service(TrafficMode::Forwarded);
        flash.spec.workload.exposure.endpoint_mode = EndpointMode::Web;
        flash.spec.workload.ports[0].protocol = TransportProtocol::Tcp;
        flash.spec.workload.ports[0].service_port = 8080;
        let host =
            public_hostname(&flash, Some("flash.heterocloud.example.com"))?.ok_or("hostname")?;
        assert_eq!(
            host,
            "f-00000000-0000-0000-0000-000000000001.flash.heterocloud.example.com"
        );
        assert!(public_hostname(&flash, None).is_err());
        let mut svc =
            desired_service_with_hostname(&flash, &owner(), Some(&host))?.ok_or("service")?;
        let value = serde_json::to_value(&svc)?;
        assert_eq!(value["spec"]["type"], "ClusterIP");
        assert!(
            value["metadata"]["labels"]
                .get("dns.heterocloud.io/publish")
                .is_none()
        );
        assert!(!value.to_string().contains("external-dns"));
        for field in [
            "loadBalancerClass",
            "allocateLoadBalancerNodePorts",
            "externalTrafficPolicy",
            "loadBalancerSourceRanges",
        ] {
            assert!(value["spec"].get(field).is_none(), "{field}");
        }
        let mut route = desired_http_route(
            &flash,
            &owner(),
            Some(&host),
            "heterocloud-flash",
            "flash-activator",
            8081,
        )?
        .ok_or("route")?;
        let value = serde_json::to_value(&route)?;
        assert_eq!(value["spec"]["hostnames"], json!([host]));
        assert_eq!(
            value["spec"]["parentRefs"],
            json!([{
                "group":"gateway.networking.k8s.io", "kind":"Gateway", "name":"heterocloud-edge",
                "namespace":"heterocloud-edge", "sectionName":"http"
            }])
        );
        assert_eq!(value["spec"]["rules"][0]["backendRefs"][0]["port"], 8080);
        assert_eq!(
            value["spec"]["rules"][0]["filters"],
            json!([{
                "type": "RequestHeaderModifier",
                "requestHeaderModifier": {"set": [
                    {"name": "X-Forwarded-Proto", "value": "https"},
                    {"name": "X-Forwarded-Port", "value": "443"}
                ]}
            }])
        );
        assert_eq!(
            value["spec"]["rules"][0]["backendRefs"][0]["name"],
            flash.name_any()
        );
        flash.spec.workload.autoscaling = Some(crate::domain::FlashAutoscaling {
            min_replicas: 0,
            max_replicas: 5,
            target_cpu_utilization_percent: Some(70),
            target_memory_utilization_percent: None,
            idle_timeout_seconds: crate::domain::DEFAULT_IDLE_TIMEOUT_SECONDS,
        });
        let cold_route = serde_json::to_value(
            desired_http_route(
                &flash,
                &owner(),
                Some(&host),
                "heterocloud-flash",
                "flash-activator",
                8081,
            )?
            .ok_or("cold route")?,
        )?;
        let cold_backend = &cold_route["spec"]["rules"][0]["backendRefs"][0];
        assert_eq!(cold_backend["name"], "flash-activator");
        assert_eq!(cold_backend["namespace"], "heterocloud-flash");
        assert_eq!(cold_backend["port"], 8081);
        let hpa = serde_json::to_value(
            desired_autoscaler(&flash, &owner(), false)?.ok_or("scale-to-zero HPA")?,
        )?;
        assert_eq!(hpa["spec"]["minReplicas"], 1);
        flash.spec.workload.autoscaling = None;
        assert_eq!(route.metadata.owner_references, Some(vec![owner()]));
        svc.spec.as_mut().ok_or("spec")?.cluster_ip = Some("10.96.0.1".into());
        assert!(web_endpoints(&flash, &svc, Some(&route), Some(&host)).is_empty());
        route.metadata.generation = Some(2);
        route.status = Some(serde_json::from_value(json!({"parents": [{
            "parentRef": value["spec"]["parentRefs"][0],
            "controllerName": "gateway.envoyproxy.io/gatewayclass-controller",
            "conditions": (["Accepted", "ResolvedRefs"].map(|kind| json!({
                "type":kind, "status":"True", "reason":"Accepted", "message":"ok",
                "observedGeneration":2, "lastTransitionTime":"2026-01-01T00:00:00Z"
            })))
        }]}))?);
        let endpoints = web_endpoints(&flash, &svc, Some(&route), Some(&host));
        assert_eq!(endpoints.len(), 1);
        assert_eq!(endpoints[0].host, host);
        assert_eq!(endpoints[0].port, 443);
        assert_eq!(endpoints[0].protocol, TransportProtocol::Tcp);
        for change in 0..5 {
            let mut stale = route.clone();
            let parent = &mut stale.status.as_mut().ok_or("status")?.parents[0];
            match change {
                0 => parent.conditions[0].observed_generation = Some(1),
                1 => parent.conditions[1].status = "False".into(),
                2 => parent.parent_ref.section_name = Some("other".into()),
                3 => parent.controller_name = "other".into(),
                _ => {
                    stale.metadata.deletion_timestamp =
                        Some(serde_json::from_value(json!("2026-01-01T00:00:00Z"))?)
                }
            }
            assert!(web_endpoints(&flash, &svc, Some(&stale), Some(&host)).is_empty());
        }
        assert!(service_endpoints(&flash, &svc, Some(&host)).is_empty());
        let policy = serde_json::to_value(desired_network_policy(&flash, &owner())?)?;
        let ingress = &policy["spec"]["ingress"];
        assert_eq!(ingress.as_array().ok_or("ingress")?.len(), 1);
        assert_eq!(ingress[0]["ports"], json!([{"port":7777,"protocol":"TCP"}]));
        assert_eq!(
            ingress[0]["from"],
            json!([{
                "namespaceSelector":{"matchLabels":{"kubernetes.io/metadata.name":"envoy-gateway-system"}},
                "podSelector":{"matchLabels":{
                    "app.kubernetes.io/component":"proxy", "app.kubernetes.io/managed-by":"envoy-gateway",
                    "app.kubernetes.io/name":"envoy", "gateway.envoyproxy.io/owning-gateway-name":"heterocloud-edge",
                    "gateway.envoyproxy.io/owning-gateway-namespace":"heterocloud-edge"
                }}
            }])
        );
        flash.spec.workload.exposure.endpoint_mode = EndpointMode::Ip;
        assert!(
            desired_http_route(
                &flash,
                &owner(),
                None,
                "heterocloud-flash",
                "flash-activator",
                8081,
            )?
            .is_none()
        );
        Ok(())
    }

    #[tokio::test]
    async fn endpoint_mode_change_preserves_normalized_pod_template()
    -> Result<(), Box<dyn std::error::Error>> {
        use super::*;
        use kube::{Client, client::Body};
        let mut flash = service(TrafficMode::Forwarded);
        flash.spec.workload.ports[0].protocol = TransportProtocol::Tcp;
        let build = |flash: &FlashService| {
            desired_deployment(
                flash,
                &owner(),
                "example.invalid/test@sha256:verified",
                1024,
                DeploymentOptions::default(),
            )
        };
        let mut current = build(&flash)?;
        current.metadata.resource_version = Some("10".into());
        let template = &mut current.spec.as_mut().ok_or("spec")?.template;
        template.spec.as_mut().ok_or("pod spec")?.dns_policy = Some("ClusterFirst".into());
        let client = Client::new(
            tower::service_fn(move |request: http::Request<Body>| async move {
                assert_eq!(request.method(), http::Method::PATCH);
                assert!(
                    request
                        .uri()
                        .query()
                        .is_some_and(|q| q.contains("dryRun=All"))
                );
                let mut preview: Deployment =
                    serde_json::from_slice(&request.into_body().collect_bytes().await?)?;
                assert_eq!(deployment_pod_generation(&preview).as_deref(), Some("1"));
                preview
                    .spec
                    .as_mut()
                    .ok_or("spec")?
                    .template
                    .spec
                    .as_mut()
                    .ok_or("pod spec")?
                    .dns_policy = Some("ClusterFirst".into());
                Ok::<_, Box<dyn std::error::Error + Send + Sync>>(
                    http::Response::builder().body(Body::from(serde_json::to_vec(&preview)?))?,
                )
            }),
            "test",
        );
        let deployments = Api::namespaced(client, "test");
        for mode in [
            EndpointMode::LoadBalancer,
            EndpointMode::Web,
            EndpointMode::Ip,
        ] {
            flash.spec.desired_generation += 1;
            flash.spec.workload.exposure.endpoint_mode = mode;
            let mut desired = build(&flash)?;
            preserve_unchanged_pod_generation(&deployments, &current, &mut desired).await?;
            assert_eq!(deployment_pod_generation(&desired).as_deref(), Some("1"));
            let mut normalized = desired.spec.as_ref().ok_or("spec")?.template.clone();
            normalized.spec.as_mut().ok_or("pod spec")?.dns_policy = Some("ClusterFirst".into());
            assert_eq!(normalized, current.spec.as_ref().ok_or("spec")?.template);
        }
        flash
            .spec
            .workload
            .env
            .insert("CHANGED".into(), "true".into());
        let mut desired = build(&flash)?;
        preserve_unchanged_pod_generation(&deployments, &current, &mut desired).await?;
        assert_eq!(
            deployment_pod_generation(&desired),
            Some(flash.spec.desired_generation.to_string())
        );
        Ok(())
    }

    #[test]
    fn source_policy_updates_load_balancer_and_pod_firewalls()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut flash = service(TrafficMode::Direct);
        flash.spec.workload.exposure.allowed_source_cidrs = vec!["192.0.2.0/24".into()];
        flash.spec.workload.exposure.denied_source_cidrs = vec!["192.0.2.128/25".into()];

        let service = serde_json::to_value(exposed_service(&flash)?)?;
        assert_eq!(
            service.pointer("/spec/loadBalancerSourceRanges"),
            Some(&json!(["192.0.2.0/25"]))
        );

        let policy = desired_network_policy(&flash, &owner())?;
        let policy = serde_json::to_value(policy)?;
        assert_eq!(
            policy.pointer("/spec/policyTypes"),
            Some(&json!(["Ingress", "Egress"]))
        );
        assert_eq!(
            policy.pointer("/spec/ingress/0/from/0/ipBlock/cidr"),
            Some(&json!("192.0.2.0/24"))
        );
        assert_eq!(
            policy.pointer("/spec/ingress/0/from/0/ipBlock/except/0"),
            Some(&json!("192.0.2.128/25"))
        );
        assert_eq!(
            policy.pointer("/spec/ingress/0/ports/0"),
            Some(&json!({"protocol": "UDP", "port": 7777}))
        );
        Ok(())
    }

    #[test]
    fn service_without_source_policy_is_still_isolated() -> Result<(), Box<dyn std::error::Error>> {
        let flash = service(TrafficMode::Forwarded);
        let service = serde_json::to_value(exposed_service(&flash)?)?;
        assert_eq!(service.pointer("/spec/loadBalancerSourceRanges"), None);
        let policy = serde_json::to_value(desired_network_policy(&flash, &owner())?)?;
        assert_eq!(
            policy.pointer("/spec/ingress/0/ports/0/port"),
            Some(&json!(7777))
        );
        assert!(
            policy
                .pointer("/spec/ingress/0/from/0/ipBlock/except")
                .and_then(Value::as_array)
                .is_some_and(|networks| networks.contains(&json!("10.0.0.0/8")))
        );
        assert_eq!(
            policy.pointer("/spec/egress/0/ports/0"),
            Some(&json!({"protocol": "UDP", "port": 53}))
        );
        assert_eq!(
            policy.pointer("/spec/egress/1/to/0/ipBlock/cidr"),
            Some(&json!("0.0.0.0/0"))
        );
        assert!(
            policy
                .pointer("/spec/egress/1/to/0/ipBlock/except")
                .and_then(Value::as_array)
                .is_some_and(|networks| networks.contains(&json!("10.0.0.0/8")))
        );
        Ok(())
    }

    #[test]
    fn forwarded_public_policy_is_enforced_before_source_nat()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut flash = service(TrafficMode::Forwarded);
        flash.spec.workload.exposure.denied_source_cidrs = vec!["198.51.100.0/24".into()];
        let service = serde_json::to_value(exposed_service(&flash)?)?;
        assert!(service.pointer("/spec/loadBalancerSourceRanges").is_some());
        let policy = serde_json::to_value(desired_network_policy_with_networks(
            &flash,
            &owner(),
            NetworkPolicyOptions {
                additional_protected_networks: &[],
                dns_networks: &[],
                secret_manager_networks: &[],
                vpc_guard_networks: &[],
                forwarded_ingress_networks: &["10.244.2.0/32".parse()?],
                activator_namespace: "heterocloud-flash",
                peer_services: &[],
                allow_activator: false,
            },
        )?)?;
        assert_eq!(
            policy.pointer("/spec/ingress/0/from/2/ipBlock/cidr"),
            Some(&json!("10.244.2.0/32"))
        );
        assert!(
            policy
                .pointer("/spec/ingress/0/from/0/ipBlock/except")
                .and_then(Value::as_array)
                .is_some_and(|networks| networks.contains(&json!("198.51.100.0/24")))
        );
        assert_eq!(
            policy.pointer("/spec/ingress/0/ports/0/port"),
            Some(&json!(7777))
        );
        Ok(())
    }

    #[test]
    fn service_without_endpoints_still_has_default_deny_network_policy()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut flash = service(TrafficMode::Forwarded);
        flash.spec.workload.ports.clear();

        assert!(desired_service(&flash, &owner())?.is_none());
        let policy = serde_json::to_value(desired_network_policy(&flash, &owner())?)?;
        assert_eq!(policy.pointer("/spec/ingress"), None);
        assert_eq!(policy["spec"]["policyTypes"], json!(["Ingress", "Egress"]));
        assert!(policy.pointer("/spec/egress/0").is_some());
        let deployment = serde_json::to_value(desired_deployment(
            &flash,
            &owner(),
            "example.invalid/udp@sha256:verified",
            1024,
            DeploymentOptions::default(),
        )?)?;
        assert_eq!(
            deployment.pointer("/spec/template/spec/containers/0/ports"),
            Some(&json!([]))
        );
        Ok(())
    }

    #[test]
    fn network_policy_omits_empty_optional_arrays() -> Result<(), Box<dyn std::error::Error>> {
        fn assert_no_empty_arrays(value: &Value) {
            match value {
                Value::Array(items) => {
                    assert!(!items.is_empty(), "optional empty arrays must be omitted");
                    for item in items {
                        assert_no_empty_arrays(item);
                    }
                }
                Value::Object(fields) => {
                    for value in fields.values() {
                        assert_no_empty_arrays(value);
                    }
                }
                _ => {}
            }
        }
        for mode in [TrafficMode::Direct, TrafficMode::Forwarded] {
            for no_ports in [false, true] {
                let mut flash = service(mode);
                if no_ports {
                    flash.spec.workload.ports.clear();
                }
                let policy = desired_network_policy(&flash, &owner())?;
                let value = serde_json::to_value(&policy)?;
                assert_no_empty_arrays(&value);
                assert_eq!(value["spec"]["policyTypes"], json!(["Ingress", "Egress"]));
                if no_ports {
                    assert!(
                        policy
                            .spec
                            .as_ref()
                            .ok_or("missing spec")?
                            .ingress
                            .is_none()
                    );
                } else {
                    assert!(
                        value
                            .pointer("/spec/ingress/0/from/1/ipBlock/except")
                            .is_none()
                    );
                }
                assert!(
                    value
                        .pointer("/spec/egress/1/to/1/ipBlock/except")
                        .is_none()
                );
                // Protected IPv4 exclusions must remain, not be normalized away.
                assert!(
                    value
                        .pointer("/spec/egress/1/to/0/ipBlock/except")
                        .and_then(Value::as_array)
                        .is_some_and(|items| items.contains(&json!("10.0.0.0/8")))
                );
            }
        }
        Ok(())
    }

    #[test]
    fn network_policy_normalization_preserves_rule_semantics()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut policy: k8s_openapi::api::networking::v1::NetworkPolicy = serde_json::from_value(
            json!({
                "spec": {
                    "podSelector": {}, "policyTypes": ["Ingress", "Egress"],
                    "ingress": [
                        {"ports": [], "from": []},
                        {"ports": [{"port": 7777, "protocol": "UDP"}], "from": [
                            {"ipBlock": {"cidr": "2000::/3", "except": []}},
                            {"namespaceSelector": {}, "podSelector": {}}
                        ]}
                    ],
                    "egress": [
                        {"ports": [], "to": []},
                        {"to": [{"ipBlock": {"cidr": "192.0.2.0/24", "except": ["192.0.2.128/25"]}}]}
                    ]
                }
            }),
        )?;
        super::normalize_network_policy(&mut policy);
        let value = serde_json::to_value(&policy)?;
        // An existing empty rule allows all; it must not be removed or synthesized.
        assert_eq!(value["spec"]["ingress"][0], json!({}));
        assert_eq!(value["spec"]["egress"][0], json!({}));
        assert_eq!(value["spec"]["podSelector"], json!({}));
        assert_eq!(
            value["spec"]["ingress"][1]["from"][1],
            json!({"namespaceSelector": {}, "podSelector": {}})
        );
        assert_eq!(
            value["spec"]["ingress"][1]["ports"],
            json!([{"port": 7777, "protocol": "UDP"}])
        );
        assert!(
            value
                .pointer("/spec/ingress/1/from/0/ipBlock/except")
                .is_none()
        );
        assert_eq!(
            value["spec"]["egress"][1]["to"][0]["ipBlock"]["except"],
            json!(["192.0.2.128/25"])
        );
        let once = policy.clone();
        super::normalize_network_policy(&mut policy);
        assert_eq!(policy, once);
        let spec = policy.spec.as_mut().ok_or("missing spec")?;
        spec.ingress = Some(Vec::new());
        spec.egress = Some(Vec::new());
        super::normalize_network_policy(&mut policy);
        let value = serde_json::to_value(policy)?;
        assert!(value.pointer("/spec/ingress").is_none());
        assert!(value.pointer("/spec/egress").is_none());
        assert_eq!(value["spec"]["policyTypes"], json!(["Ingress", "Egress"]));
        Ok(())
    }

    #[test]
    fn network_policy_converges_after_server_omits_empty_slices()
    -> Result<(), Box<dyn std::error::Error>> {
        use k8s_openapi::api::networking::v1::NetworkPolicy;
        // Model Go's omitempty wire representation for these generated specs.
        // This models wire normalization and generation comparison, not the full SSA engine.
        fn server_roundtrip(policy: &NetworkPolicy) -> Result<NetworkPolicy, serde_json::Error> {
            fn omit_arrays(value: &mut Value) {
                match value {
                    Value::Object(fields) => {
                        fields.retain(|_, value| !value.as_array().is_some_and(Vec::is_empty));
                        for value in fields.values_mut() {
                            omit_arrays(value);
                        }
                    }
                    Value::Array(items) => {
                        for item in items {
                            omit_arrays(item);
                        }
                    }
                    _ => {}
                }
            }
            let mut value = serde_json::to_value(policy)?;
            omit_arrays(&mut value);
            serde_json::from_value(value)
        }
        for no_ports in [false, true] {
            let mut flash = service(TrafficMode::Forwarded);
            if no_ports {
                flash.spec.workload.ports.clear();
            }
            let desired = desired_network_policy(&flash, &owner())?;
            let mut old_wire = serde_json::to_value(&desired)?;
            old_wire["spec"]["egress"][1]["to"][1]["ipBlock"]["except"] = json!([]);
            if no_ports {
                old_wire["spec"]["ingress"] = json!([]);
            }
            let old_desired: NetworkPolicy = serde_json::from_value(old_wire)?;
            let mut persisted = server_roundtrip(&old_desired)?;
            let mut generation = 1;
            // The old desired representation differs again after each serialization.
            for _ in 0..2 {
                if persisted.spec != old_desired.spec {
                    generation += 1;
                }
                persisted = server_roundtrip(&old_desired)?;
            }
            assert_eq!(generation, 3);
            for _ in 0..10 {
                if persisted.spec != desired.spec {
                    generation += 1;
                }
                persisted = server_roundtrip(&desired)?;
            }
            assert_eq!(generation, 3);
            assert_eq!(persisted.spec, desired.spec);
        }
        Ok(())
    }

    #[test]
    fn optional_same_organization_access_uses_tenant_label()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut flash = service(TrafficMode::Forwarded);
        flash.spec.workload.egress.allow_same_organization = true;
        let policy = serde_json::to_value(desired_network_policy(&flash, &owner())?)?;
        assert_eq!(
            policy.pointer(
                "/spec/egress/1/to/0/podSelector/matchLabels/flash.heterocloud.io~1organization"
            ),
            Some(&json!("00000000-0000-0000-0000-000000000002"))
        );
        Ok(())
    }
}
