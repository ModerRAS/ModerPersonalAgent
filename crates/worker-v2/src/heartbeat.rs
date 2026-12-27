//! Heartbeat configuration negotiation.
//!
//! The Brain advertises `{config_version, heartbeat_interval_ms, offline_timeout_ms}`
//! in `RegisterAck` / `HeartbeatAck` frames. The Worker applies a newer version
//! and answers with `HeartbeatConfigAck { version }`.
//!
//! **Offline detection may only tighten after that ACK arrives.** Until then the
//! Brain keeps using the old confirmed threshold (and never less than the
//! pending threshold, so a pending config can never tighten liveness early).
//! Losing an ACK therefore cannot make a healthy Worker that still follows the
//! old heartbeat interval look offline. Every later `HeartbeatAck` repeats the
//! pending advertisement and the Worker re-emits the ACK for its already
//! applied, identical config; the Brain only switches thresholds once such an
//! ACK actually arrives. A same-version advertisement with different thresholds
//! is rejected as conflicting.
//!
//! All functions are pure and clock-injected: the caller supplies milliseconds.

use crate::pb;
use thiserror::Error;

/// Default heartbeat interval both sides assume before any config is applied.
pub const LEGACY_HEARTBEAT_INTERVAL_MS: u64 = 15_000;
/// Default offline timeout (three heartbeat intervals).
pub const LEGACY_OFFLINE_TIMEOUT_MS: u64 = 45_000;
/// An offline timeout must be at least this many heartbeat intervals.
pub const MIN_OFFLINE_MULTIPLIER: u64 = 3;

/// Validated heartbeat configuration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HeartbeatConfig {
    /// Monotonic configuration version; `0` is reserved for the legacy baseline.
    pub version: u64,
    pub interval_ms: u64,
    pub offline_timeout_ms: u64,
}

impl HeartbeatConfig {
    /// Validate thresholds and build a config.
    ///
    /// `interval_ms` must be non-zero and `offline_timeout_ms` must be at least
    /// `interval_ms * MIN_OFFLINE_MULTIPLIER` (checked arithmetic).
    pub fn new(
        version: u64,
        interval_ms: u64,
        offline_timeout_ms: u64,
    ) -> Result<Self, HeartbeatError> {
        if interval_ms == 0 {
            return Err(HeartbeatError::InvalidConfig(
                "heartbeat_interval_ms must be greater than zero",
            ));
        }
        let minimum = interval_ms.checked_mul(MIN_OFFLINE_MULTIPLIER).ok_or(
            HeartbeatError::InvalidConfig(
                "heartbeat_interval_ms is too large to derive a safe offline timeout",
            ),
        )?;
        if offline_timeout_ms < minimum {
            return Err(HeartbeatError::InvalidConfig(
                "offline_timeout_ms must be at least 3x heartbeat_interval_ms",
            ));
        }
        Ok(Self {
            version,
            interval_ms,
            offline_timeout_ms,
        })
    }

    /// The legacy, lenient default: version 0, 15 s heartbeat, 45 s offline.
    pub const fn legacy() -> Self {
        Self {
            version: 0,
            interval_ms: LEGACY_HEARTBEAT_INTERVAL_MS,
            offline_timeout_ms: LEGACY_OFFLINE_TIMEOUT_MS,
        }
    }

    fn revalidate(self) -> Result<Self, HeartbeatError> {
        Self::new(self.version, self.interval_ms, self.offline_timeout_ms)
    }
}

/// Heartbeat negotiation / timing errors.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum HeartbeatError {
    #[error("invalid heartbeat config: {0}")]
    InvalidConfig(&'static str),
    #[error("config version {proposed} is not newer than the last issued version {last_issued}")]
    VersionNotMonotonic { proposed: u64, last_issued: u64 },
    #[error("config ack version {ack_version} is stale (expected {expected:?})")]
    StaleAckVersion {
        ack_version: u64,
        expected: Option<u64>,
    },
    #[error("config ack version {0} does not match any issued configuration")]
    UnknownAckVersion(u64),
    #[error("config version {version} was already applied with different thresholds")]
    ConflictingConfigVersion { version: u64 },
}

/// Liveness verdict from a `HeartbeatMonitor`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Liveness {
    Online { elapsed_ms: u64, threshold_ms: u64 },
    Offline { elapsed_ms: u64, threshold_ms: u64 },
}

impl Liveness {
    pub fn is_online(self) -> bool {
        matches!(self, Liveness::Online { .. })
    }
}

/// Brain-side per-Worker heartbeat monitor.
///
/// `confirmed` is the config the Worker has ACKed. `pending` is advertised but
/// not yet acknowledged. A heartbeat arriving after the threshold produces
/// `Liveness::Offline`; because the caller only marks a Worker offline from
/// this verdict, ACK loss cannot trigger a premature offline transition.
#[derive(Debug, Clone)]
pub struct HeartbeatMonitor {
    confirmed: HeartbeatConfig,
    pending: Option<HeartbeatConfig>,
    /// Highest version ever advertised; prevents reusing an old version even
    /// after its pending slot was superseded.
    last_issued_version: u64,
    last_seen_ms: u64,
    fence_epoch: u64,
}

impl HeartbeatMonitor {
    /// Start monitoring a Worker at `now_ms` with the config the Worker is
    /// already known to use (the legacy defaults for a fresh Worker, or the
    /// persisted confirmed config for a reconnecting one).
    pub fn new(
        initial: HeartbeatConfig,
        fence_epoch: u64,
        now_ms: u64,
    ) -> Result<Self, HeartbeatError> {
        let initial = initial.revalidate()?;
        Ok(Self {
            confirmed: initial,
            pending: None,
            last_issued_version: initial.version,
            last_seen_ms: now_ms,
            fence_epoch,
        })
    }

    /// Config currently in force for offline detection (Worker has ACKed it).
    pub fn confirmed_config(&self) -> HeartbeatConfig {
        self.confirmed
    }

    /// Advertised but not yet acknowledged config, if any.
    pub fn pending_config(&self) -> Option<HeartbeatConfig> {
        self.pending
    }

    /// The config advertised in heartbeat acks right now.
    pub fn advertised_config(&self) -> HeartbeatConfig {
        self.pending.unwrap_or(self.confirmed)
    }

    pub fn last_seen_ms(&self) -> u64 {
        self.last_seen_ms
    }

    pub fn fence_epoch(&self) -> u64 {
        self.fence_epoch
    }

    /// Offline threshold in force right now.
    ///
    /// Until the pending version is acknowledged this is the larger of the old
    /// confirmed threshold and the pending threshold: it can only stay the same
    /// or become more lenient, never tighter. After the ACK it is the newly
    /// confirmed threshold.
    pub fn effective_offline_timeout_ms(&self) -> u64 {
        match self.pending {
            Some(pending) => self
                .confirmed
                .offline_timeout_ms
                .max(pending.offline_timeout_ms),
            None => self.confirmed.offline_timeout_ms,
        }
    }

    /// Advertise a new configuration. Its version must be strictly greater than
    /// every version issued before. Replacing an unacknowledged pending config
    /// with an even newer one is allowed; the superseded version can no longer
    /// be acknowledged successfully.
    pub fn announce_config(&mut self, config: HeartbeatConfig) -> Result<(), HeartbeatError> {
        let config = config.revalidate()?;
        if config.version <= self.last_issued_version {
            return Err(HeartbeatError::VersionNotMonotonic {
                proposed: config.version,
                last_issued: self.last_issued_version,
            });
        }
        self.last_issued_version = config.version;
        self.pending = Some(config);
        Ok(())
    }

    /// Record an inbound heartbeat at `now_ms` and build the `HeartbeatAck`
    /// carrying the pending (or confirmed) advertisement. The pending config is
    /// repeated until acknowledged, so a lost `HeartbeatConfigAck` is retried.
    pub fn on_heartbeat(&mut self, now_ms: u64) -> pb::HeartbeatAck {
        if now_ms > self.last_seen_ms {
            self.last_seen_ms = now_ms;
        }
        let advertised = self.advertised_config();
        pb::HeartbeatAck {
            server_time_ms: now_ms,
            config_version: advertised.version,
            heartbeat_interval_ms: advertised.interval_ms,
            offline_timeout_ms: advertised.offline_timeout_ms,
            fence_epoch: self.fence_epoch,
        }
    }

    /// Apply a `HeartbeatConfigAck`. Only the exact currently pending version
    /// is accepted; older/duplicate acks are stale and never roll the config
    /// back or switch thresholds.
    pub fn on_config_ack(&mut self, ack_version: u64) -> Result<HeartbeatConfig, HeartbeatError> {
        if let Some(pending) = self.pending {
            if ack_version == pending.version {
                self.confirmed = pending;
                self.pending = None;
                return Ok(pending);
            }
        }
        if ack_version <= self.last_issued_version {
            Err(HeartbeatError::StaleAckVersion {
                ack_version,
                expected: self.pending.map(|p| p.version),
            })
        } else {
            Err(HeartbeatError::UnknownAckVersion(ack_version))
        }
    }

    /// Evaluate liveness at `now_ms`. A Worker is offline once the time since
    /// its last heartbeat reaches the effective threshold.
    pub fn check_liveness(&self, now_ms: u64) -> Liveness {
        let elapsed_ms = now_ms.saturating_sub(self.last_seen_ms);
        let threshold_ms = self.effective_offline_timeout_ms();
        if elapsed_ms >= threshold_ms {
            Liveness::Offline {
                elapsed_ms,
                threshold_ms,
            }
        } else {
            Liveness::Online {
                elapsed_ms,
                threshold_ms,
            }
        }
    }
}

/// Worker-side heartbeat state. Remembers the config it applied. It adopts
/// (and ACKs) only a strictly newer valid version, re-emits the ACK when the
/// identical applied version is advertised again (lost-ACK recovery), ignores
/// older versions, and rejects invalid or conflicting advertisements.
#[derive(Debug, Clone)]
pub struct HeartbeatAgent {
    worker_id: String,
    instance_id: String,
    current: HeartbeatConfig,
}

impl HeartbeatAgent {
    /// Build the agent with the config it already applied (legacy defaults for
    /// a fresh Worker, or the persisted value otherwise).
    pub fn new(
        worker_id: impl Into<String>,
        instance_id: impl Into<String>,
        initial: HeartbeatConfig,
    ) -> Result<Self, HeartbeatError> {
        let worker_id = worker_id.into();
        let instance_id = instance_id.into();
        if worker_id.is_empty() || instance_id.is_empty() {
            return Err(HeartbeatError::InvalidConfig(
                "worker_id and instance_id must be non-empty",
            ));
        }
        Ok(Self {
            worker_id,
            instance_id,
            current: initial.revalidate()?,
        })
    }

    /// Config the Worker is currently applying.
    pub fn current_config(&self) -> HeartbeatConfig {
        self.current
    }

    fn current_ack(&self, version: u64) -> pb::HeartbeatConfigAck {
        pb::HeartbeatConfigAck {
            worker_id: self.worker_id.clone(),
            instance_id: self.instance_id.clone(),
            version,
        }
    }

    fn consider(
        &mut self,
        advertised: HeartbeatConfig,
    ) -> Result<Option<pb::HeartbeatConfigAck>, HeartbeatError> {
        if advertised.version > self.current.version {
            self.current = advertised;
            return Ok(Some(self.current_ack(advertised.version)));
        }
        if advertised.version == self.current.version {
            if advertised == self.current {
                // The Brain repeats an unacknowledged pending advertisement.
                // Re-emit the ACK for the already applied version without
                // changing the config, so a lost HeartbeatConfigAck is retried.
                return Ok(Some(self.current_ack(self.current.version)));
            }
            return Err(HeartbeatError::ConflictingConfigVersion {
                version: advertised.version,
            });
        }
        // Older versions are stale: never roll back and do not ACK them.
        Ok(None)
    }

    /// Apply the config advertised by a `HeartbeatAck`.
    ///
    /// * A strictly newer valid version is adopted and ACKed.
    /// * Repeating the already applied version with identical thresholds does
    ///   not change the config but re-emits `HeartbeatConfigAck { version }`,
    ///   which lets the Brain recover when an earlier ACK was lost.
    /// * An older (stale) version is ignored and yields `None`.
    /// * Invalid thresholds, or a reused version with different thresholds, are
    ///   rejected and leave the current config untouched.
    pub fn on_heartbeat_ack(
        &mut self,
        ack: &pb::HeartbeatAck,
    ) -> Result<Option<pb::HeartbeatConfigAck>, HeartbeatError> {
        let advertised = HeartbeatConfig::new(
            ack.config_version,
            ack.heartbeat_interval_ms,
            ack.offline_timeout_ms,
        )?;
        self.consider(advertised)
    }

    /// Apply the config carried by `RegisterAck` with the same adoption and
    /// re-ACK rules as `on_heartbeat_ack`.
    pub fn on_register_ack(
        &mut self,
        ack: &pb::RegisterAck,
    ) -> Result<Option<pb::HeartbeatConfigAck>, HeartbeatError> {
        let advertised = HeartbeatConfig::new(
            ack.config_version,
            ack.heartbeat_interval_ms,
            ack.offline_timeout_ms,
        )?;
        self.consider(advertised)
    }

    /// Build a heartbeat to send at `sent_at_ms` using the applied config.
    pub fn heartbeat(&self, sent_at_ms: u64) -> pb::Heartbeat {
        pb::Heartbeat {
            worker_id: self.worker_id.clone(),
            instance_id: self.instance_id.clone(),
            sent_at_ms,
            config_version: self.current.version,
        }
    }

    /// Timestamp at which the next heartbeat is due, given when the last one
    /// was sent, using the currently applied interval.
    pub fn next_heartbeat_at_ms(&self, last_sent_ms: u64) -> u64 {
        last_sent_ms.saturating_add(self.current.interval_ms)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cfg(version: u64, interval_ms: u64, offline_timeout_ms: u64) -> HeartbeatConfig {
        HeartbeatConfig::new(version, interval_ms, offline_timeout_ms).unwrap()
    }

    #[test]
    fn legacy_defaults_are_fifteen_second_heartbeats_with_45s_timeout() {
        let legacy = HeartbeatConfig::legacy();
        assert_eq!(legacy.version, 0);
        assert_eq!(legacy.interval_ms, 15_000);
        assert_eq!(legacy.offline_timeout_ms, 45_000);
        assert_eq!(legacy.revalidate().unwrap(), legacy);
    }

    #[test]
    fn config_validation_rejects_unsafe_thresholds() {
        assert!(matches!(
            HeartbeatConfig::new(1, 0, 30),
            Err(HeartbeatError::InvalidConfig(_))
        ));
        // Must be at least 3x the interval.
        assert!(HeartbeatConfig::new(1, 10, 29).is_err());
        assert!(HeartbeatConfig::new(1, 10, 30).is_ok());
        assert!(HeartbeatConfig::new(1, u64::MAX, u64::MAX).is_err());
    }

    #[test]
    fn pending_tightening_does_not_apply_before_ack() {
        // Old config: 30 s heartbeat, 120 s offline. New: 10 s / 30 s.
        let mut monitor = HeartbeatMonitor::new(cfg(0, 30_000, 120_000), 7, 0).unwrap();
        monitor.announce_config(cfg(1, 10_000, 30_000)).unwrap();
        assert_eq!(monitor.effective_offline_timeout_ms(), 120_000);
        // A worker still on the old 30 s cadence stays online beyond 30 s...
        let mut now = 0;
        for _ in 0..4 {
            now += 30_000;
            let _ = monitor.on_heartbeat(now);
            assert!(monitor.check_liveness(now + 119_999).is_online());
        }
        assert_eq!(now, 120_000);
        assert!(!monitor.check_liveness(now + 120_000).is_online());

        // ACK arrives: only now may the tighter threshold be used.
        let applied = monitor.on_config_ack(1).unwrap();
        assert_eq!(applied.version, 1);
        assert_eq!(monitor.effective_offline_timeout_ms(), 30_000);
        assert!(monitor.check_liveness(now + 29_999).is_online());
        assert_eq!(
            monitor.check_liveness(now + 30_000),
            Liveness::Offline {
                elapsed_ms: 30_000,
                threshold_ms: 30_000
            }
        );
    }

    #[test]
    fn lost_ack_is_retried_by_later_heartbeat_acks_and_normal_worker_stays_online() {
        let mut monitor = HeartbeatMonitor::new(cfg(0, 30_000, 120_000), 3, 0).unwrap();
        let mut agent = HeartbeatAgent::new("w1", "i1", cfg(0, 30_000, 120_000)).unwrap();
        monitor.announce_config(cfg(2, 10_000, 30_000)).unwrap();

        // Advertisement reaches the worker; the worker's ACK is lost.
        let now = 30_000;
        let ack = monitor.on_heartbeat(now);
        assert_eq!(ack.config_version, 2);
        let lost_ack = agent.on_heartbeat_ack(&ack).unwrap().expect("must ack v2");
        assert_eq!(lost_ack.version, 2);
        assert_eq!(
            monitor.on_config_ack(1),
            Err(HeartbeatError::StaleAckVersion {
                ack_version: 1,
                expected: Some(2)
            })
        );
        drop(lost_ack);

        // The worker now heartbeats every 10 s; the Brain still applies 120 s.
        let mut now = 30_000;
        for _ in 0..12 {
            now += 10_000;
            let hb = agent.heartbeat(now);
            assert_eq!(hb.config_version, 2);
            let ack = monitor.on_heartbeat(now);
            assert_eq!(ack.config_version, 2, "pending advertisement must repeat");
            assert!(monitor.check_liveness(now + 9_999).is_online());
            // Even 119 s after the last heartbeat it is not offline under old threshold.
            assert!(monitor.check_liveness(now + 119_999).is_online());
        }
        assert_eq!(now, 150_000);

        // The repeated HeartbeatAck makes the worker re-emit the ACK for the
        // already applied version without changing its config again. Before
        // that ACK reaches the Brain, the old lenient threshold is still used.
        let retried = agent
            .on_heartbeat_ack(&ack)
            .unwrap()
            .expect("repeated advertisement must re-emit the ACK");
        assert_eq!(retried.version, 2);
        assert_eq!(retried.worker_id, "w1");
        assert_eq!(retried.instance_id, "i1");
        assert_eq!(agent.current_config(), cfg(2, 10_000, 30_000));
        assert_eq!(monitor.confirmed_config().version, 0);
        assert_eq!(monitor.effective_offline_timeout_ms(), 120_000);

        // This time the ACK arrives; only now do thresholds tighten.
        assert_eq!(monitor.on_config_ack(retried.version).unwrap().version, 2);
        assert_eq!(monitor.effective_offline_timeout_ms(), 30_000);
        assert!(monitor.check_liveness(now + 29_999).is_online());
        assert!(!monitor.check_liveness(now + 30_000).is_online());
    }

    #[test]
    fn old_worker_that_never_received_new_config_keeps_old_interval_without_flapping() {
        let mut monitor = HeartbeatMonitor::new(cfg(0, 30_000, 120_000), 1, 0).unwrap();
        monitor.announce_config(cfg(1, 10_000, 30_000)).unwrap();
        // No ack, worker heartbeats on the old 30 s cadence for 10 minutes.
        let mut now = 0;
        for _ in 0..20 {
            now += 30_000;
            let _ = monitor.on_heartbeat(now);
            assert!(monitor.check_liveness(now + 30_000).is_online());
        }
        assert_eq!(now, 600_000);
        assert_eq!(monitor.pending_config().unwrap().version, 1);
        assert_eq!(monitor.confirmed_config().version, 0);
    }

    #[test]
    fn pending_more_lenient_config_never_tightens_old_threshold() {
        let mut monitor = HeartbeatMonitor::new(cfg(0, 10_000, 30_000), 1, 0).unwrap();
        monitor.announce_config(cfg(1, 20_000, 60_000)).unwrap();
        assert_eq!(monitor.effective_offline_timeout_ms(), 60_000);
        assert!(monitor.check_liveness(45_000).is_online());
        monitor.on_config_ack(1).unwrap();
        assert_eq!(monitor.effective_offline_timeout_ms(), 60_000);
    }

    #[test]
    fn config_versions_must_strictly_increase() {
        let mut monitor = HeartbeatMonitor::new(cfg(4, 10_000, 30_000), 1, 0).unwrap();
        assert_eq!(
            monitor.announce_config(cfg(4, 10_000, 30_000)),
            Err(HeartbeatError::VersionNotMonotonic {
                proposed: 4,
                last_issued: 4
            })
        );
        assert_eq!(
            monitor.announce_config(cfg(3, 10_000, 30_000)),
            Err(HeartbeatError::VersionNotMonotonic {
                proposed: 3,
                last_issued: 4
            })
        );
        assert!(monitor.pending_config().is_none());
        monitor.announce_config(cfg(5, 10_000, 30_000)).unwrap();
        assert!(monitor.pending_config().is_some());
        // Announcing 5 again is not monotonic even while it is pending.
        assert!(monitor.announce_config(cfg(5, 11_000, 33_000)).is_err());
        monitor.announce_config(cfg(6, 20_000, 60_000)).unwrap();
        assert_eq!(monitor.advertised_config().version, 6);
    }

    #[test]
    fn superseded_pending_version_cannot_be_acknowledged() {
        let mut monitor = HeartbeatMonitor::new(cfg(1, 15_000, 45_000), 1, 0).unwrap();
        monitor.announce_config(cfg(2, 10_000, 30_000)).unwrap();
        monitor.announce_config(cfg(3, 20_000, 60_000)).unwrap();
        // ACK for superseded v2 is stale, state is unchanged.
        assert_eq!(
            monitor.on_config_ack(2),
            Err(HeartbeatError::StaleAckVersion {
                ack_version: 2,
                expected: Some(3)
            })
        );
        assert_eq!(monitor.confirmed_config().version, 1);
        assert_eq!(monitor.pending_config().unwrap().version, 3);
        assert_eq!(monitor.effective_offline_timeout_ms(), 60_000);
        // Duplicate / unknown acks are rejected.
        assert_eq!(
            monitor.on_config_ack(1),
            Err(HeartbeatError::StaleAckVersion {
                ack_version: 1,
                expected: Some(3)
            })
        );
        assert_eq!(
            monitor.on_config_ack(9),
            Err(HeartbeatError::UnknownAckVersion(9))
        );
        assert_eq!(monitor.on_config_ack(3).unwrap().version, 3);
        assert_eq!(monitor.confirmed_config().version, 3);
        assert!(monitor.pending_config().is_none());
        // Re-acknowledging the confirmed version is stale, never re-applied.
        assert_eq!(
            monitor.on_config_ack(3),
            Err(HeartbeatError::StaleAckVersion {
                ack_version: 3,
                expected: None
            })
        );
    }

    #[test]
    fn worker_adopts_only_newer_valid_configs_and_reacks_the_applied_version() {
        let mut agent = HeartbeatAgent::new("w1", "inst", HeartbeatConfig::legacy()).unwrap();
        let mut ack = pb::HeartbeatAck {
            server_time_ms: 1,
            config_version: 2,
            heartbeat_interval_ms: 10_000,
            offline_timeout_ms: 30_000,
            fence_epoch: 5,
        };
        let emitted = agent.on_heartbeat_ack(&ack).unwrap().unwrap();
        assert_eq!(emitted.worker_id, "w1");
        assert_eq!(emitted.instance_id, "inst");
        assert_eq!(emitted.version, 2);
        assert_eq!(agent.current_config(), cfg(2, 10_000, 30_000));

        // Repeated advertisement of the applied version: config unchanged, but
        // the ACK is re-emitted so a lost HeartbeatConfigAck can be retried.
        let re_ack = agent
            .on_heartbeat_ack(&ack)
            .unwrap()
            .expect("repeated advertisement must re-ack");
        assert_eq!(re_ack.worker_id, "w1");
        assert_eq!(re_ack.instance_id, "inst");
        assert_eq!(re_ack.version, 2);
        assert_eq!(agent.current_config(), cfg(2, 10_000, 30_000));
        // Same version with different thresholds is a protocol violation and
        // cannot silently adopt or acknowledge different values.
        let mut conflicting = ack;
        conflicting.heartbeat_interval_ms = 20_000;
        conflicting.offline_timeout_ms = 60_000;
        assert_eq!(
            agent.on_heartbeat_ack(&conflicting),
            Err(HeartbeatError::ConflictingConfigVersion { version: 2 })
        );
        assert_eq!(agent.current_config(), cfg(2, 10_000, 30_000));
        // Stale version with different thresholds: ignored, cannot roll back.
        ack.config_version = 1;
        ack.heartbeat_interval_ms = 20_000;
        ack.offline_timeout_ms = 60_000;
        assert!(agent.on_heartbeat_ack(&ack).unwrap().is_none());
        assert_eq!(agent.current_config(), cfg(2, 10_000, 30_000));
        // Invalid newer advertisement: rejected, config unchanged.
        ack.config_version = 3;
        ack.heartbeat_interval_ms = 10_000;
        ack.offline_timeout_ms = 10_000;
        assert!(agent.on_heartbeat_ack(&ack).is_err());
        assert_eq!(agent.current_config(), cfg(2, 10_000, 30_000));
        assert_eq!(agent.heartbeat(7).config_version, 2);
    }

    #[test]
    fn worker_heartbeat_cadence_switches_after_ack_and_register_ack_works() {
        let mut agent = HeartbeatAgent::new("w1", "inst", HeartbeatConfig::legacy()).unwrap();
        assert_eq!(agent.next_heartbeat_at_ms(1_000), 16_000);
        let register_ack = pb::RegisterAck {
            worker_id: "w1".into(),
            credential: None,
            heartbeat_interval_ms: 10_000,
            offline_timeout_ms: 30_000,
            config_version: 1,
            fence_epoch: 1,
            brain_version: "test".into(),
            protocol_version: 2,
        };
        let emitted = agent.on_register_ack(&register_ack).unwrap().unwrap();
        assert_eq!(emitted.version, 1);
        assert_eq!(agent.next_heartbeat_at_ms(1_000), 11_000);
        // RegisterAck replay with the same version does not change the
        // cadence again, but re-emits the ACK (lost-ACK recovery).
        let replay = agent
            .on_register_ack(&register_ack)
            .unwrap()
            .expect("replayed RegisterAck must re-ack the applied version");
        assert_eq!(replay.version, 1);
        assert_eq!(agent.next_heartbeat_at_ms(1_000), 11_000);
        assert_eq!(agent.current_config(), cfg(1, 10_000, 30_000));
    }

    #[test]
    fn full_negotiation_round_trip_through_proto_messages() {
        let mut monitor = HeartbeatMonitor::new(HeartbeatConfig::legacy(), 9, 0).unwrap();
        let mut agent = HeartbeatAgent::new("w1", "inst", HeartbeatConfig::legacy()).unwrap();

        monitor.announce_config(cfg(1, 10_000, 30_000)).unwrap();
        let ack = monitor.on_heartbeat(10_000);
        assert_eq!(ack.fence_epoch, 9);
        assert_eq!(ack.server_time_ms, 10_000);
        let worker_ack = agent.on_heartbeat_ack(&ack).unwrap().unwrap();
        monitor.on_config_ack(worker_ack.version).unwrap();
        assert_eq!(monitor.confirmed_config(), agent.current_config());
        assert_eq!(monitor.confirmed_config().version, 1);
        assert!(monitor.pending_config().is_none());
        assert_eq!(agent.heartbeat(20_000).config_version, 1);
    }

    #[test]
    fn monitor_constructor_and_timestamp_regression_are_safe() {
        let invalid = HeartbeatConfig {
            version: 0,
            interval_ms: 0,
            offline_timeout_ms: 0,
        };
        assert!(HeartbeatMonitor::new(invalid, 1, 0).is_err());
        let mut monitor = HeartbeatMonitor::new(cfg(0, 10_000, 30_000), 1, 50_000).unwrap();
        let ack = monitor.on_heartbeat(40_000);
        assert_eq!(ack.server_time_ms, 40_000);
        assert_eq!(
            monitor.last_seen_ms(),
            50_000,
            "last_seen never moves backwards"
        );
        assert!(!monitor.check_liveness(80_000).is_online());
        assert!(monitor.check_liveness(79_999).is_online());
    }
}
