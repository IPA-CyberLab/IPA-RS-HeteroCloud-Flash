//! Compile mutually accepted public TCP/UDP peers into same-namespace pod rules.
//! Never add node IPs to the Internet allow-list or select unrelated ports.
use std::{collections::BTreeSet, sync::Arc};

use serde_json::{Value, json};
use uuid::Uuid;

use crate::{
    crd::FlashService,
    domain::{EndpointMode, ExposureType, FlashEgressMode, FlashPeerMode, FlashPeerRule},
};

fn accepts(rule: &FlashPeerRule, owner: &FlashService, other: &FlashService) -> bool {
    match rule.mode {
        FlashPeerMode::Disabled => false,
        FlashPeerMode::SameOrganization => owner.spec.organization_id == other.spec.organization_id,
        FlashPeerMode::Selected => Uuid::parse_str(&other.spec.service_instance_id)
            .is_ok_and(|id| rule.service_ids.contains(&id)),
        FlashPeerMode::All => true,
    }
}

fn eligible(service: &FlashService) -> bool {
    let workload = &service.spec.workload;
    service.metadata.deletion_timestamp.is_none()
        && !workload.stopped
        && workload.public_peers.as_ref().is_some_and(|peers| {
            peers
                .validate(
                    workload.exposure.kind == ExposureType::Public
                        && workload.exposure.endpoint_mode != EndpointMode::Web
                        && !workload.ports.is_empty(),
                    workload.egress.mode != FlashEgressMode::Disabled,
                )
                .is_ok()
        })
}

fn permits(source: &FlashService, target: &FlashService) -> bool {
    let (Some(outgoing), Some(incoming)) = (
        &source.spec.workload.public_peers,
        &target.spec.workload.public_peers,
    ) else {
        return false;
    };
    accepts(&outgoing.egress, source, target) && accepts(&incoming.ingress, target, source)
}

fn selector(service: &FlashService) -> Value {
    json!({"podSelector": {"matchLabels": {
        "app.kubernetes.io/name": "heterocloud-flash",
        "flash.heterocloud.io/organization": service.spec.organization_id,
        "flash.heterocloud.io/instance": service.spec.service_instance_id
    }}})
}

fn ports(service: &FlashService) -> Vec<Value> {
    service
        .spec
        .workload
        .ports
        .iter()
        .filter(|p| p.service_port != 0 && p.container_port != 0)
        .map(|p| (p.protocol.as_kubernetes(), p.container_port))
        .collect::<BTreeSet<_>>()
        .into_iter()
        .map(|(protocol, port)| json!({"protocol":protocol,"port":port}))
        .collect()
}

pub(crate) fn append_rules(
    local: &FlashService,
    services: &[Arc<FlashService>],
    ingress: &mut Vec<Value>,
    egress: &mut Vec<Value>,
) {
    if !eligible(local) {
        return;
    }
    // The reflector does not guarantee order. Stable rendering avoids spurious policy changes.
    let mut peers = services
        .iter()
        .filter(|s| {
            s.metadata.namespace == local.metadata.namespace
                && s.spec.service_instance_id != local.spec.service_instance_id
                && eligible(s)
        })
        .collect::<Vec<_>>();
    peers.sort_unstable_by_key(|s| &s.spec.service_instance_id);
    let mut sources = Vec::new();
    for peer in peers {
        if permits(peer, local) {
            sources.push(selector(peer));
        }
        if permits(local, peer) {
            // Keep each target with its own published ports. Empty ports means ALL in Kubernetes.
            let published = ports(peer);
            if !published.is_empty() {
                egress.push(json!({"to":[selector(peer)],"ports":published}));
            }
        }
    }
    let published = ports(local);
    if !sources.is_empty() && !published.is_empty() {
        ingress.push(json!({"from":sources,"ports":published}));
    }
}
