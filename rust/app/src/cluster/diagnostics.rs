//! Finite, public-safe session diagnostics. Never format an underlying error here.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SessionEnd {
    AuthenticationRejected,
    AuthenticationTimeout,
    RegistrationTimeout,
    HeartbeatTimeout,
    LeaseChannelTimeout,
    TransportFailure,
    SendFailure,
    ChannelClosed,
    RemoteClose,
    RemoteEof,
    UnsupportedFrame,
    MalformedFrame,
    StaleFrame,
    ApplicationRejected,
    DatabaseFailure,
    MasterRecovery,
    LocalStateFailure,
    LocalShutdown,
    LocalRestart,
}

impl SessionEnd {
    pub(crate) fn label(self) -> &'static str {
        match self {
            Self::AuthenticationRejected => "authentication_rejected",
            Self::AuthenticationTimeout => "authentication_timeout",
            Self::RegistrationTimeout => "registration_timeout",
            Self::HeartbeatTimeout => "heartbeat_timeout",
            Self::LeaseChannelTimeout => "lease_channel_timeout",
            Self::TransportFailure => "transport_failure",
            Self::SendFailure => "send_failure",
            Self::ChannelClosed => "channel_closed",
            Self::RemoteClose => "remote_close",
            Self::RemoteEof => "remote_eof",
            Self::UnsupportedFrame => "unsupported_frame",
            Self::MalformedFrame => "malformed_frame",
            Self::StaleFrame => "stale_frame",
            Self::ApplicationRejected => "application_rejected",
            Self::DatabaseFailure => "database_failure",
            Self::MasterRecovery => "master_recovery",
            Self::LocalStateFailure => "local_state_failure",
            Self::LocalShutdown => "local_shutdown",
            Self::LocalRestart => "local_restart",
        }
    }
}

impl std::fmt::Display for SessionEnd {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.label())
    }
}
impl std::error::Error for SessionEnd {}

pub(crate) struct SessionLog {
    side: &'static str,
    pub(crate) worker: Option<String>,
    pub(crate) session: Option<String>,
    pub(crate) reason: SessionEnd,
    pub(crate) disconnect_persistence_failed: bool,
}

impl SessionLog {
    pub(crate) fn new(side: &'static str) -> Self {
        Self {
            side,
            worker: None,
            session: None,
            reason: SessionEnd::LocalShutdown,
            disconnect_persistence_failed: false,
        }
    }
}

// Correlation fields can come from a peer. Reject, rather than truncate or quote,
// anything outside the bounded identifier alphabet before it reaches the log.
pub(crate) fn safe_id(value: Option<&str>) -> &str {
    value
        .filter(|value| {
            !value.is_empty()
                && value.len() <= 128
                && value
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || b"_-".contains(&byte))
        })
        .unwrap_or("-")
}

impl Drop for SessionLog {
    fn drop(&mut self) {
        tracing::warn!(
            side = self.side,
            worker = safe_id(self.worker.as_deref()),
            session = safe_id(self.session.as_deref()),
            reason = self.reason.label(),
            disconnect_persistence_failed = self.disconnect_persistence_failed,
            "Forest control session terminated"
        );
    }
}
