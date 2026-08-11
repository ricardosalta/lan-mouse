use std::{
    collections::HashMap,
    time::{Duration, Instant},
};

use input_event::KeyboardEvent;

// Capability negotiation reuses Ack's existing u32 payload, so the wire format
// stays unchanged and old peers continue to accept the handshake.
pub(crate) const KEY_LEASE_OFFER_ACK: u32 = 0x4b4c_5331; // "KLS1"
pub(crate) const KEY_LEASE_ACCEPT_ACK: u32 = 0x4b4c_4131; // "KLA1"

pub(crate) const KEY_HEARTBEAT_INTERVAL: Duration = Duration::from_millis(100);
pub(crate) const KEY_LEASE_TIMEOUT: Duration = Duration::from_millis(500);
pub(crate) const KEY_LEASE_SCAN_INTERVAL: Duration = Duration::from_millis(50);
const KEY_ORDER_TOMBSTONE_TIMEOUT: Duration = Duration::from_secs(5);

pub(crate) fn serial_is_newer(candidate: u32, previous: u32) -> bool {
    let delta = candidate.wrapping_sub(previous);
    delta != 0 && delta < (1_u32 << 31)
}

#[derive(Default)]
pub(crate) struct KeyLeaseSender {
    held: HashMap<u32, u32>,
    last_transition_time: Option<u32>,
}

impl KeyLeaseSender {
    pub(crate) fn key_event(&mut self, time: u32, key: u32, state: u8) -> KeyboardEvent {
        if state != 0 {
            if let Some(&generation) = self.held.get(&key) {
                return KeyboardEvent::Key {
                    time: generation,
                    key,
                    state,
                };
            }

            let time = self.next_transition_time(time);
            self.held.insert(key, time);
            KeyboardEvent::Key { time, key, state }
        } else {
            let time = self.next_transition_time(time);
            self.held.remove(&key);
            KeyboardEvent::Key { time, key, state }
        }
    }

    pub(crate) fn heartbeats(&self) -> Vec<KeyboardEvent> {
        let mut held = self
            .held
            .iter()
            .map(|(&key, &time)| (key, time))
            .collect::<Vec<_>>();
        held.sort_unstable_by_key(|&(key, _)| key);
        held.into_iter()
            .map(|(key, time)| KeyboardEvent::Key {
                time,
                key,
                state: 1,
            })
            .collect()
    }

    pub(crate) fn synthetic_release(&mut self, key: u32) -> KeyboardEvent {
        let time = self
            .last_transition_time
            .map_or(1, |last| last.wrapping_add(1));
        self.last_transition_time = Some(time);
        self.held.remove(&key);
        KeyboardEvent::Key {
            time,
            key,
            state: 0,
        }
    }

    pub(crate) fn clear_held(&mut self) {
        self.held.clear();
    }

    fn next_transition_time(&mut self, observed: u32) -> u32 {
        let time = match self.last_transition_time {
            None => observed,
            Some(previous) if serial_is_newer(observed, previous) => observed,
            Some(previous) => previous.wrapping_add(1),
        };
        self.last_transition_time = Some(time);
        time
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum KeyEventDecision {
    Forward,
    RefreshOnly,
    Drop,
}

#[derive(Clone, Copy)]
struct LastKeyEvent {
    time: u32,
    seen_at: Instant,
}

#[derive(Clone, Copy)]
struct HeldKey {
    generation: u32,
    refreshed_at: Instant,
}

#[derive(Default)]
pub(crate) struct KeyLeaseReceiver {
    held: HashMap<u32, HeldKey>,
    last_events: HashMap<u32, LastKeyEvent>,
}

impl KeyLeaseReceiver {
    pub(crate) fn observe(
        &mut self,
        time: u32,
        key: u32,
        state: u8,
        now: Instant,
    ) -> KeyEventDecision {
        self.forget_old_tombstone(key, now);

        if state == 0 {
            return self.observe_up(time, key, now);
        }

        if let Some(generation) = self.held.get(&key).map(|held| held.generation) {
            if time == generation {
                let held = self.held.get_mut(&key).expect("held key");
                held.refreshed_at = now;
                if let Some(last) = self.last_events.get_mut(&key) {
                    last.seen_at = now;
                }
                return KeyEventDecision::RefreshOnly;
            }

            if !self.is_newer_than_last(key, time) {
                return KeyEventDecision::Drop;
            }

            let held = self.held.get_mut(&key).expect("held key");
            held.generation = time;
            held.refreshed_at = now;
            self.last_events
                .insert(key, LastKeyEvent { time, seen_at: now });
            return KeyEventDecision::RefreshOnly;
        }

        if !self.is_newer_than_last(key, time) {
            return KeyEventDecision::Drop;
        }

        self.last_events
            .insert(key, LastKeyEvent { time, seen_at: now });
        self.held.insert(
            key,
            HeldKey {
                generation: time,
                refreshed_at: now,
            },
        );
        KeyEventDecision::Forward
    }

    fn observe_up(&mut self, time: u32, key: u32, now: Instant) -> KeyEventDecision {
        if !self.is_newer_than_last(key, time) {
            return KeyEventDecision::Drop;
        }

        self.last_events
            .insert(key, LastKeyEvent { time, seen_at: now });
        self.held.remove(&key);
        KeyEventDecision::Forward
    }

    fn is_newer_than_last(&self, key: u32, time: u32) -> bool {
        self.last_events
            .get(&key)
            .is_none_or(|previous| serial_is_newer(time, previous.time))
    }

    fn forget_old_tombstone(&mut self, key: u32, now: Instant) {
        if self.held.contains_key(&key) {
            return;
        }
        if self
            .last_events
            .get(&key)
            .is_some_and(|last| now.duration_since(last.seen_at) > KEY_ORDER_TOMBSTONE_TIMEOUT)
        {
            self.last_events.remove(&key);
        }
    }

    pub(crate) fn expired_keys(&mut self, now: Instant) -> Vec<u32> {
        let mut expired = self
            .held
            .iter()
            .filter_map(|(&key, held)| {
                (now.duration_since(held.refreshed_at) > KEY_LEASE_TIMEOUT).then_some(key)
            })
            .collect::<Vec<_>>();

        expired.sort_unstable();
        for key in &expired {
            self.held.remove(key);
        }
        expired
    }

    pub(crate) fn clear_held(&mut self) {
        self.held.clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn serial_comparison_handles_wraparound() {
        assert!(serial_is_newer(5, u32::MAX - 5));
        assert!(!serial_is_newer(u32::MAX - 5, 5));
        assert!(!serial_is_newer(7, 7));
    }

    #[test]
    fn sender_makes_real_transitions_strictly_ordered() {
        let mut sender = KeyLeaseSender::default();
        let KeyboardEvent::Key { time: first, .. } = sender.key_event(5000, 30, 1) else {
            unreachable!()
        };
        let KeyboardEvent::Key { time: up, .. } = sender.key_event(5000, 30, 0) else {
            unreachable!()
        };
        let KeyboardEvent::Key { time: next, .. } = sender.key_event(5000, 30, 1) else {
            unreachable!()
        };
        assert_eq!((first, up, next), (5000, 5001, 5002));
    }

    #[test]
    fn sender_heartbeats_keep_the_original_down_generation() {
        let mut sender = KeyLeaseSender::default();
        let _ = sender.key_event(100, 14, 1);
        let repeated = sender.key_event(200, 14, 1);
        let heartbeat = sender.heartbeats().pop().expect("heartbeat");
        assert_eq!(
            repeated,
            KeyboardEvent::Key {
                time: 100,
                key: 14,
                state: 1
            }
        );
        assert_eq!(heartbeat, repeated);
    }

    #[test]
    fn receiver_refreshes_held_generation_but_rejects_it_after_release() {
        let start = Instant::now();
        let mut receiver = KeyLeaseReceiver::default();
        assert_eq!(
            receiver.observe(100, 14, 1, start),
            KeyEventDecision::Forward
        );
        assert_eq!(
            receiver.observe(100, 14, 1, start + Duration::from_millis(100)),
            KeyEventDecision::RefreshOnly
        );
        assert_eq!(
            receiver.observe(101, 14, 0, start + Duration::from_millis(200)),
            KeyEventDecision::Forward
        );
        assert_eq!(
            receiver.observe(100, 14, 1, start + Duration::from_millis(250)),
            KeyEventDecision::Drop
        );
    }

    #[test]
    fn expired_lease_cannot_be_resurrected_by_delayed_heartbeat() {
        let start = Instant::now();
        let mut receiver = KeyLeaseReceiver::default();
        assert_eq!(
            receiver.observe(200, 14, 1, start),
            KeyEventDecision::Forward
        );
        assert_eq!(
            receiver.expired_keys(start + KEY_LEASE_TIMEOUT + Duration::from_millis(1)),
            vec![14]
        );
        assert_eq!(
            receiver.observe(
                200,
                14,
                1,
                start + KEY_LEASE_TIMEOUT + Duration::from_millis(2)
            ),
            KeyEventDecision::Drop
        );
    }

    #[test]
    fn global_release_tombstone_rejects_old_heartbeat() {
        let start = Instant::now();
        let mut receiver = KeyLeaseReceiver::default();
        assert_eq!(
            receiver.observe(250, 14, 1, start),
            KeyEventDecision::Forward
        );
        receiver.clear_held();
        assert_eq!(
            receiver.observe(250, 14, 1, start + Duration::from_millis(1)),
            KeyEventDecision::Drop
        );
    }

    #[test]
    fn rapid_down_up_down_survives_reordering() {
        let start = Instant::now();
        let mut receiver = KeyLeaseReceiver::default();
        assert_eq!(
            receiver.observe(300, 30, 1, start),
            KeyEventDecision::Forward
        );
        assert_eq!(
            receiver.observe(301, 30, 0, start),
            KeyEventDecision::Forward
        );
        assert_eq!(
            receiver.observe(302, 30, 1, start),
            KeyEventDecision::Forward
        );
        assert_eq!(receiver.observe(301, 30, 0, start), KeyEventDecision::Drop);
    }

    #[test]
    fn new_receiver_session_accepts_a_reset_clock() {
        let start = Instant::now();
        let mut old_session = KeyLeaseReceiver::default();
        assert_eq!(
            old_session.observe(900_000, 30, 1, start),
            KeyEventDecision::Forward
        );
        let mut new_session = KeyLeaseReceiver::default();
        assert_eq!(
            new_session.observe(10, 30, 1, start),
            KeyEventDecision::Forward
        );
    }
}
