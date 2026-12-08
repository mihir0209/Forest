use super::*;

fn master() -> chrono::DateTime<chrono::FixedOffset> {
    chrono::DateTime::parse_from_rfc3339("2026-12-06T00:00:00Z").unwrap()
}

#[test]
fn delayed_assignment_uses_durable_expiry_instead_of_a_fresh_duration() {
    let auth_sent = Instant::now();
    let clock = SessionClock::new(&master().to_rfc3339(), auth_sent).unwrap();
    let expiry = (master() + chrono::Duration::seconds(20)).to_rfc3339();
    let deadline = auth_sent + Duration::from_secs(60);
    assert_eq!(
        clock
            .assignment_lease_at(&expiry, deadline, auth_sent + Duration::from_secs(12))
            .unwrap(),
        auth_sent + Duration::from_secs(20),
        "delayed assignment cannot extend the durable reservation"
    );
}

#[test]
fn delayed_assignment_cannot_revive_an_expired_durable_lease() {
    let auth_sent = Instant::now();
    let clock = SessionClock::new(&master().to_rfc3339(), auth_sent).unwrap();
    let expiry = (master() + chrono::Duration::seconds(20)).to_rfc3339();
    for elapsed in [20, 21, 25, 40] {
        assert!(
            clock
                .assignment_lease_at(
                    &expiry,
                    auth_sent + Duration::from_secs(60),
                    auth_sent + Duration::from_secs(elapsed)
                )
                .is_err(),
            "expired assignment must fail closed at session second {elapsed}"
        );
    }
}

#[test]
fn master_deadlines_ignore_worker_wall_clock_offsets() {
    let auth_sent = Instant::now();
    for master_offset_ms in [-32_700, 0, 32_700] {
        let master = master() + chrono::Duration::milliseconds(master_offset_ms);
        let clock = SessionClock::new(&master.to_rfc3339(), auth_sent).unwrap();
        // Shift all master timestamps instead of changing either host clock.
        // A renewal 30 seconds into the session still has exactly 20 seconds.
        let now = auth_sent + Duration::from_secs(30);
        assert_eq!(
            clock
                .deadline_at(
                    &(master + chrono::Duration::seconds(50)).to_rfc3339(),
                    20,
                    now
                )
                .unwrap(),
            auth_sent + Duration::from_secs(50)
        );
    }
}

#[test]
fn delayed_auth_and_frames_cannot_restart_the_absolute_lease_budget() {
    let auth_sent = Instant::now();
    // AUTH_OK is stamped by the master after AUTH reaches it. Map its stamp
    // back to pre-send time, not reception time: all transit/auth delay is lost
    // from the local allowance, which can only expire earlier than the master.
    let clock = SessionClock::new(&master().to_rfc3339(), auth_sent).unwrap();
    let expires = (master() + chrono::Duration::seconds(20)).to_rfc3339();
    assert_eq!(
        clock
            .deadline_at(&expires, 20, auth_sent + Duration::from_secs(3))
            .unwrap(),
        auth_sent + Duration::from_secs(20)
    );
    let job_deadline = auth_sent + Duration::from_secs(60);
    for delay in [3, 7, 12, 19] {
        assert_eq!(
            clock
                .renewal_deadline_at(
                    &expires,
                    auth_sent + Duration::from_secs(20),
                    job_deadline,
                    auth_sent + Duration::from_secs(delay),
                )
                .unwrap(),
            Some(auth_sent + Duration::from_secs(20))
        );
    }
    for delay in [7, 12, 19] {
        assert_eq!(
            clock
                .assignment_lease_at(
                    &expires,
                    job_deadline,
                    auth_sent + Duration::from_secs(delay)
                )
                .unwrap(),
            auth_sent + Duration::from_secs(20)
        );
    }
    assert!(
        clock
            .assignment_lease_at(&expires, job_deadline, auth_sent + Duration::from_secs(25))
            .is_err()
    );
    assert_eq!(
        clock
            .assignment_lease_at(
                &expires,
                auth_sent + Duration::from_secs(18),
                auth_sent + Duration::from_secs(12)
            )
            .unwrap(),
        auth_sent + Duration::from_secs(18)
    );
}

#[test]
fn invalid_expired_and_excessive_master_deadlines_fail_closed() {
    let auth_sent = Instant::now();
    assert!(SessionClock::new("invalid-auth-timestamp", auth_sent).is_err());
    let clock = SessionClock::new(&master().to_rfc3339(), auth_sent).unwrap();
    for expiry in [
        "invalid".to_owned(),
        master().to_rfc3339(),
        (master() - chrono::Duration::seconds(1)).to_rfc3339(),
        (master() + chrono::Duration::seconds(21)).to_rfc3339(),
    ] {
        assert!(clock.deadline_at(&expiry, 20, auth_sent).is_err());
    }
    let deadline = auth_sent + Duration::from_secs(60);
    for expiry in [
        "invalid".to_owned(),
        master().to_rfc3339(),
        (master() - chrono::Duration::seconds(1)).to_rfc3339(),
        (master() + chrono::Duration::seconds(21)).to_rfc3339(),
    ] {
        assert!(
            clock
                .assignment_lease_at(&expiry, deadline, auth_sent)
                .is_err()
        );
    }
    assert!(
        clock
            .assignment_lease_at(
                &(master() + chrono::Duration::seconds(1)).to_rfc3339(),
                auth_sent,
                auth_sent
            )
            .is_err()
    );
    assert!(
        clock
            .deadline_at(
                &(master() + chrono::Duration::seconds(3601)).to_rfc3339(),
                3600,
                auth_sent
            )
            .is_err()
    );
}

#[test]
fn renewal_cannot_resurrect_an_expired_local_lease_and_stays_capped_by_job() {
    let auth_sent = Instant::now();
    let clock = SessionClock::new(&master().to_rfc3339(), auth_sent).unwrap();
    let now = auth_sent + Duration::from_secs(15);
    let expiry = (master() + chrono::Duration::seconds(35)).to_rfc3339();
    let deadline = auth_sent + Duration::from_secs(30);
    for old_lease in [now - Duration::from_secs(1), now] {
        assert_eq!(
            clock
                .renewal_deadline_at(&expiry, old_lease, deadline, now)
                .unwrap(),
            None
        );
    }
    assert_eq!(
        clock
            .renewal_deadline_at(&expiry, now + Duration::from_secs(1), deadline, now)
            .unwrap(),
        Some(deadline)
    );
    for expiry in [
        "invalid".to_owned(),
        (master() + chrono::Duration::seconds(15)).to_rfc3339(),
        (master() + chrono::Duration::seconds(36)).to_rfc3339(),
    ] {
        assert!(
            clock
                .renewal_deadline_at(&expiry, now + Duration::from_secs(1), deadline, now)
                .is_err()
        );
    }
    assert_eq!(
        clock
            .renewal_deadline_at(&expiry, now + Duration::from_secs(1), now, now)
            .unwrap(),
        None
    );
}
