//! User-visible deployment policy. Persistent writers use a drain-before-start update.
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct DeploymentPolicy {
    #[serde(default = "default_strategy")]
    pub strategy: String,
    /// Do not mount a persistent home. Existing disks remain retained.
    #[serde(default)]
    pub stateless: bool,
    #[serde(default = "default_deadline")]
    pub deadline_seconds: u32,
    #[serde(default = "default_rollback")]
    pub auto_rollback: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub health_check: Option<HealthCheck>,
    /// Restart a running container after consecutive failed checks.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub liveness_check: Option<LivenessCheck>,
}

#[derive(Clone, Debug, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct HealthCheck {
    pub port: u16,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct LivenessCheck {
    #[schemars(range(min = 1, max = 65535))]
    pub port: u16,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(length(max = 1024))]
    pub path: Option<String>,
    #[serde(default = "default_liveness_period")]
    #[schemars(range(min = 1, max = 3600))]
    pub period_seconds: u16,
    #[serde(default = "default_liveness_timeout")]
    #[schemars(range(min = 1, max = 3600))]
    pub timeout_seconds: u16,
    #[serde(default = "default_liveness_failures")]
    #[schemars(range(min = 1, max = 255))]
    pub failure_threshold: u8,
}

fn default_liveness_period() -> u16 {
    10
}

fn default_liveness_timeout() -> u16 {
    1
}

fn default_liveness_failures() -> u8 {
    3
}

fn valid_probe_endpoint(port: u16, path: Option<&str>) -> bool {
    port > 0
        && path.is_none_or(|path| {
            path.starts_with('/') && path.len() <= 1024 && !path.chars().any(char::is_control)
        })
}

impl LivenessCheck {
    fn validate(&self) -> Result<(), &'static str> {
        if !valid_probe_endpoint(self.port, self.path.as_deref()) {
            return Err("liveness check requires a nonzero port and an absolute HTTP path");
        }
        if !(1..=3600).contains(&self.period_seconds) {
            return Err("liveness check period_seconds must be between 1 and 3600");
        }
        if !(1..=self.period_seconds).contains(&self.timeout_seconds) {
            return Err("liveness check timeout_seconds must be between 1 and period_seconds");
        }
        if self.failure_threshold == 0 {
            return Err("liveness check failure_threshold must be between 1 and 255");
        }
        Ok(())
    }
}

fn default_strategy() -> String {
    "auto".into()
}
fn default_deadline() -> u32 {
    600
}
fn default_rollback() -> bool {
    true
}

impl Default for DeploymentPolicy {
    fn default() -> Self {
        Self {
            strategy: default_strategy(),
            stateless: false,
            deadline_seconds: default_deadline(),
            auto_rollback: true,
            health_check: None,
            liveness_check: None,
        }
    }
}

impl DeploymentPolicy {
    pub fn validate(&self) -> Result<(), &'static str> {
        if !matches!(self.strategy.as_str(), "auto" | "rolling" | "recreate") {
            return Err("deployment strategy must be auto, rolling, or recreate");
        }
        if self.strategy == "rolling" && !self.stateless {
            return Err(
                "rolling deployments require stateless=true; persistent homes are retained without being mounted",
            );
        }
        if !(60..=3600).contains(&self.deadline_seconds) {
            return Err("deployment deadline must be between 60 and 3600 seconds");
        }
        if let Some(check) = &self.health_check
            && !valid_probe_endpoint(check.port, check.path.as_deref())
        {
            return Err("health check requires a nonzero port and an absolute HTTP path");
        }
        if let Some(check) = &self.liveness_check {
            check.validate()?;
        }
        Ok(())
    }
}
