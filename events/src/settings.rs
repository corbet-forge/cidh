//! The event ConfigMap's namespace and name and the Job template label key: deployment values taken only from the
//! environment, with no compiled-in default.

/// The deployment names of `cidh-events`, read from the environment.
#[derive(Clone, Debug)]
pub struct Settings {
    /// `CIDH_EVENTS_NAMESPACE`.
    pub namespace: String,
    /// `CIDH_EVENTS_CONFIGMAP`.
    pub configmap: String,
    /// `CIDH_EVENTS_TEMPLATE_LABEL`.
    pub template_label: String,
}

impl Settings {
    pub fn from_env() -> Result<Settings, String> {
        let required = |name: &str, what: &str| {
            std::env::var(name)
                .ok()
                .filter(|v| !v.is_empty())
                .ok_or_else(|| format!("{name}: names {what}; there is no default"))
        };
        Ok(Settings {
            namespace: required(
                "CIDH_EVENTS_NAMESPACE",
                "the namespace holding the event ConfigMap",
            )?,
            configmap: required("CIDH_EVENTS_CONFIGMAP", "the event ConfigMap")?,
            template_label: required(
                "CIDH_EVENTS_TEMPLATE_LABEL",
                "the label key that marks a Job's CronJob template",
            )?,
        })
    }
}
