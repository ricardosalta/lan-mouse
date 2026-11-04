use std::{
    collections::HashMap,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use input_event::{KeyboardEvent, PointerEvent};

// Capability negotiation reuses Ack's existing u32 payload, so the wire format
// stays unchanged and old peers continue to accept the handshake.
pub(crate) const KEY_LEASE_OFFER_ACK: u32 = 0x4b4c_5331; // "KLS1"
pub(crate) const KEY_LEASE_ACCEPT_ACK: u32 = 0x4b4c_4131; // "KLA1"
// Version 2 additionally leases held mouse buttons. A v2 receiver offers KLS2;
// a v2 sender answers KLA2 (keys + buttons) and still answers KLS1 with KLA1.
// A v1-only sender does not recognise KLS2, so a v2 receiver paired with it
// falls back to no leases (stale-peer release only), not to key-only leases.
pub(crate) const INPUT_LEASE_OFFER_ACK: u32 = 0x4b4c_5332; // "KLS2"
pub(crate) const INPUT_LEASE_ACCEPT_ACK: u32 = 0x4b4c_4132; // "KLA2"

pub(crate) const KEY_HEARTBEAT_INTERVAL: Duration = Duration::from_millis(100);
pub(crate) const KEY_LEASE_TIMEOUT: Duration = Duration::from_millis(500);
pub(crate) const KEY_LEASE_SCAN_INTERVAL: Duration = Duration::from_millis(50);
const KEY_ORDER_TOMBSTONE_TIMEOUT: Duration = Duration::from_secs(5);

/// Wall-clock milliseconds truncated to the u32 serial space; wraparound is
/// handled by `serial_is_newer`.
fn wall_clock_millis() -> u32 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(1, |d| d.as_millis() as u32)
}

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
        let time = self.transition(time, key, state != 0);
        KeyboardEvent::Key { time, key, state }
    }

    /// Button counterpart of `key_event`; `button` ids live in their own sender.
    pub(crate) fn button_event(&mut self, time: u32, button: u32, state: u32) -> PointerEvent {
        self.button_event_with_fallback(time, button, state, wall_clock_millis())
    }

    /// Some capture backends (Windows) report button time 0. Without a real
    /// clock, a restarted sender would begin again at generation 0 and the
    /// receiver's ordering tombstones (kept while the peer address stays
    /// alive) would drop its first presses. Substitute `fallback` for 0.
    fn button_event_with_fallback(
        &mut self,
        time: u32,
        button: u32,
        state: u32,
        fallback: u32,
    ) -> PointerEvent {
        let time = if time == 0 { fallback } else { time };
        let time = self.transition(time, button, state != 0);
        PointerEvent::Button {
            time,
            button,
            state,
        }
    }

    /// Returns the generation to send: repeats of a held id reuse its down
    /// generation; real transitions get a strictly newer serial.
    fn transition(&mut self, time: u32, id: u32, down: bool) -> u32 {
        if down {
            if let Some(&generation) = self.held.get(&id) {
                return generation;
            }
            let time = self.next_transition_time(time);
            self.held.insert(id, time);
            time
        } else {
            let time = self.next_transition_time(time);
            self.held.remove(&id);
            time
        }
    }

    fn held_sorted(&self) -> Vec<(u32, u32)> {
        let mut held = self
            .held
            .iter()
            .map(|(&id, &time)| (id, time))
            .collect::<Vec<_>>();
        held.sort_unstable_by_key(|&(id, _)| id);
        held
    }

    pub(crate) fn heartbeats(&self) -> Vec<KeyboardEvent> {
        self.held_sorted()
            .into_iter()
            .map(|(key, time)| KeyboardEvent::Key {
                time,
                key,
                state: 1,
            })
            .collect()
    }

    pub(crate) fn button_heartbeats(&self) -> Vec<PointerEvent> {
        self.held_sorted()
            .into_iter()
            .map(|(button, time)| PointerEvent::Button {
                time,
                button,
                state: 1,
            })
            .collect()
    }

    pub(crate) fn held_ids(&self) -> Vec<u32> {
        self.held_sorted().into_iter().map(|(id, _)| id).collect()
    }

    fn synthetic_release_time(&mut self, id: u32) -> u32 {
        let time = self
            .last_transition_time
            .map_or(1, |last| last.wrapping_add(1));
        self.last_transition_time = Some(time);
        self.held.remove(&id);
        time
    }

    pub(crate) fn synthetic_release(&mut self, key: u32) -> KeyboardEvent {
        let time = self.synthetic_release_time(key);
        KeyboardEvent::Key {
            time,
            key,
            state: 0,
        }
    }

    pub(crate) fn synthetic_button_release(&mut self, button: u32) -> PointerEvent {
        let time = self.synthetic_release_time(button);
        PointerEvent::Button {
            time,
            button,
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

    #[test]
    fn button_sender_heartbeats_and_releases_held_buttons() {
        let mut sender = KeyLeaseSender::default();
        let down = sender.button_event(0, input_event::BTN_RIGHT, 1);
        let PointerEvent::Button {
            time: generation, ..
        } = down
        else {
            unreachable!()
        };
        assert_eq!(
            sender.button_heartbeats(),
            vec![PointerEvent::Button {
                time: generation,
                button: input_event::BTN_RIGHT,
                state: 1
            }]
        );
        assert_eq!(sender.held_ids(), vec![input_event::BTN_RIGHT]);
        let release = sender.synthetic_button_release(input_event::BTN_RIGHT);
        let PointerEvent::Button {
            time: up, state, ..
        } = release
        else {
            unreachable!()
        };
        assert!(serial_is_newer(up, generation));
        assert_eq!(state, 0);
        assert!(sender.button_heartbeats().is_empty());
    }

    #[test]
    fn button_with_zero_timestamps_still_orders_transitions() {
        let mut sender = KeyLeaseSender::default();
        let mut receiver = KeyLeaseReceiver::default();
        let start = Instant::now();
        let times = [(1, 0), (0, 1), (1, 2)].map(|(state, _)| {
            match sender.button_event(0, input_event::BTN_RIGHT, state) {
                PointerEvent::Button { time, .. } => (time, state as u8),
                _ => unreachable!(),
            }
        });
        for (time, state) in times {
            assert_eq!(
                receiver.observe(time, input_event::BTN_RIGHT, state, start),
                KeyEventDecision::Forward
            );
        }
        // a lost release: the lease expires and the button is reported once
        assert_eq!(
            receiver.expired_keys(start + KEY_LEASE_TIMEOUT + Duration::from_millis(1)),
            vec![input_event::BTN_RIGHT]
        );
    }

    fn observe_button(
        receiver: &mut KeyLeaseReceiver,
        event: PointerEvent,
        now: Instant,
    ) -> KeyEventDecision {
        let PointerEvent::Button {
            time,
            button,
            state,
        } = event
        else {
            unreachable!()
        };
        receiver.observe(time, button, u8::from(state != 0), now)
    }

    /// Delivers the sender's heartbeats at `now` and returns the receiver's
    /// decisions.
    fn deliver_heartbeats(
        sender: &KeyLeaseSender,
        receiver: &mut KeyLeaseReceiver,
        now: Instant,
    ) -> Vec<KeyEventDecision> {
        sender
            .button_heartbeats()
            .into_iter()
            .map(|heartbeat| observe_button(receiver, heartbeat, now))
            .collect()
    }

    #[test]
    fn held_right_button_survives_normal_keepalive() {
        let start = Instant::now();
        let mut sender = KeyLeaseSender::default();
        let mut receiver = KeyLeaseReceiver::default();
        let down = sender.button_event(1_000, input_event::BTN_RIGHT, 1);
        assert_eq!(
            observe_button(&mut receiver, down, start),
            KeyEventDecision::Forward
        );

        // 5 s of 100 ms heartbeats, with the receiver scanning every 50 ms
        let mut now = start;
        for _ in 0..50 {
            for _ in 0..2 {
                now += KEY_LEASE_SCAN_INTERVAL;
                assert!(receiver.expired_keys(now).is_empty());
            }
            assert_eq!(
                deliver_heartbeats(&sender, &mut receiver, now),
                vec![KeyEventDecision::RefreshOnly]
            );
        }

        let up = sender.button_event(2_000, input_event::BTN_RIGHT, 0);
        assert_eq!(
            observe_button(&mut receiver, up, now),
            KeyEventDecision::Forward
        );
        assert!(
            receiver
                .expired_keys(now + KEY_LEASE_TIMEOUT * 2)
                .is_empty()
        );
    }

    #[test]
    fn held_right_button_released_once_after_lease_expiry_with_lost_packets() {
        let start = Instant::now();
        let mut sender = KeyLeaseSender::default();
        let mut receiver = KeyLeaseReceiver::default();
        let down = sender.button_event(1_000, input_event::BTN_RIGHT, 1);
        assert_eq!(
            observe_button(&mut receiver, down, start),
            KeyEventDecision::Forward
        );
        let last_refresh = start + KEY_HEARTBEAT_INTERVAL * 3;
        let mut now = start;
        while now < last_refresh {
            now += KEY_HEARTBEAT_INTERVAL;
            deliver_heartbeats(&sender, &mut receiver, now);
        }
        // a heartbeat captured in flight before the release, delivered late
        let stale_heartbeat = sender.button_heartbeats().pop().expect("heartbeat");

        // the button-up is lost, and a released button is no longer heartbeated
        let _lost_up = sender.button_event(1_400, input_event::BTN_RIGHT, 0);
        assert!(sender.button_heartbeats().is_empty());

        // not released early ...
        assert!(
            receiver
                .expired_keys(last_refresh + KEY_LEASE_TIMEOUT)
                .is_empty()
        );
        // ... released once the lease runs out ...
        let expiry = last_refresh + KEY_LEASE_TIMEOUT + Duration::from_millis(1);
        assert_eq!(receiver.expired_keys(expiry), vec![input_event::BTN_RIGHT]);
        // ... and only once
        assert!(
            receiver
                .expired_keys(expiry + KEY_LEASE_SCAN_INTERVAL)
                .is_empty()
        );
        // a delayed heartbeat of the released press cannot press it again
        assert_eq!(
            observe_button(&mut receiver, stale_heartbeat, expiry),
            KeyEventDecision::Drop
        );
        assert!(
            receiver
                .expired_keys(expiry + KEY_LEASE_TIMEOUT * 2)
                .is_empty()
        );
    }

    #[test]
    fn long_drag_with_steady_renewals_is_not_interrupted() {
        let start = Instant::now();
        let mut sender = KeyLeaseSender::default();
        let mut receiver = KeyLeaseReceiver::default();
        let down = sender.button_event(1_000, input_event::BTN_RIGHT, 1);
        assert_eq!(
            observe_button(&mut receiver, down, start),
            KeyEventDecision::Forward
        );

        // 30 s right-drag. Two of every five heartbeats are lost, so the
        // receiver sees gaps of up to 300 ms, still inside the lease.
        let mut now = start;
        for tick in 1..=300_u32 {
            for _ in 0..2 {
                now += KEY_LEASE_SCAN_INTERVAL;
                assert!(
                    receiver.expired_keys(now).is_empty(),
                    "drag interrupted at tick {tick}"
                );
            }
            // a repeated down from the capture backend reuses the held generation
            if tick % 50 == 0 {
                let repeat = sender.button_event(1_000 + tick, input_event::BTN_RIGHT, 1);
                assert_eq!(
                    observe_button(&mut receiver, repeat, now),
                    KeyEventDecision::RefreshOnly
                );
            }
            if tick % 5 >= 2 {
                assert_eq!(
                    deliver_heartbeats(&sender, &mut receiver, now),
                    vec![KeyEventDecision::RefreshOnly]
                );
            }
        }

        let up = sender.button_event(40_000, input_event::BTN_RIGHT, 0);
        assert_eq!(
            observe_button(&mut receiver, up, now),
            KeyEventDecision::Forward
        );
        assert!(
            receiver
                .expired_keys(now + KEY_LEASE_TIMEOUT * 2)
                .is_empty()
        );
    }

    #[test]
    fn zero_button_timestamps_stay_ordered_across_sender_restart() {
        let start = Instant::now();
        let mut receiver = KeyLeaseReceiver::default();
        let mut sender = KeyLeaseSender::default();
        for state in [1, 0] {
            let event = sender.button_event_with_fallback(0, input_event::BTN_RIGHT, state, 50_000);
            assert_eq!(
                observe_button(&mut receiver, event, start),
                KeyEventDecision::Forward
            );
        }

        // the sender restarts (fresh state) 2 s later while the receiver
        // still remembers the previous generations
        let mut restarted = KeyLeaseSender::default();
        let down = restarted.button_event_with_fallback(0, input_event::BTN_RIGHT, 1, 52_000);
        assert_eq!(
            observe_button(&mut receiver, down, start + Duration::from_secs(2)),
            KeyEventDecision::Forward
        );
    }
}
