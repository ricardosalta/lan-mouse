use ashpd::{
    desktop::{
        PersistMode, Session,
        remote_desktop::{
            Axis, DeviceType, KeyState, NotifyPointerAxisOptions, RemoteDesktop,
            SelectDevicesOptions,
        },
    },
    zbus::AsyncDrop,
};
use async_trait::async_trait;
use std::collections::HashMap;

use futures::FutureExt;
use input_event::{
    Event::{Keyboard, Pointer},
    KeyboardEvent, PointerEvent,
};

use crate::error::EmulationError;

use super::{Emulation, EmulationHandle, error::XdpEmulationCreationError};

pub(crate) struct DesktopPortalEmulation {
    proxy: RemoteDesktop,
    session: Session<RemoteDesktop>,
    scroll_remainders: HashMap<EmulationHandle, [i32; 2]>,
    pointer_speed: f64,
}

/// Factor applied to incoming pointer motion. Peers send motion in their own
/// pixels, so a peer with a denser or larger screen moves the pointer too fast.
const POINTER_SPEED_VAR: &str = "LAN_MOUSE_POINTER_SPEED";

/// Parses the pointer speed factor, falling back to 1.0 (unchanged motion).
fn parse_pointer_speed(value: Option<&str>) -> f64 {
    let Some(value) = value else {
        return 1.0;
    };
    match value.trim().parse::<f64>() {
        Ok(speed) if (0.05..=10.0).contains(&speed) => speed,
        _ => {
            log::warn!("ignoring {POINTER_SPEED_VAR}={value:?}: expected 0.05 to 10");
            1.0
        }
    }
}

fn accumulate_discrete_scroll(remainder: &mut i32, value: i32) -> i32 {
    let total = i64::from(*remainder) + i64::from(value);
    let steps = total / 120;
    *remainder = (total % 120) as i32;
    steps as i32
}

impl DesktopPortalEmulation {
    pub(crate) async fn new() -> Result<DesktopPortalEmulation, XdpEmulationCreationError> {
        log::debug!("connecting to org.freedesktop.portal.RemoteDesktop portal ...");
        let proxy = RemoteDesktop::new().await?;

        // retry when user presses the cancel button
        log::debug!("creating session ...");
        let session = proxy.create_session(Default::default()).await?;

        log::debug!("selecting devices ...");
        let options = SelectDevicesOptions::default()
            .set_devices(DeviceType::Keyboard | DeviceType::Pointer)
            .set_persist_mode(PersistMode::ExplicitlyRevoked);
        proxy.select_devices(&session, options).await?;

        log::info!("requesting permission for input emulation");
        let _devices = proxy
            .start(&session, None, Default::default())
            .await?
            .response()?;

        log::debug!("started session");
        let session = session;

        let pointer_speed =
            parse_pointer_speed(std::env::var(POINTER_SPEED_VAR).ok().as_deref());
        log::info!("pointer speed factor: {pointer_speed}");

        Ok(Self {
            proxy,
            session,
            scroll_remainders: HashMap::new(),
            pointer_speed,
        })
    }
}

#[async_trait]
impl Emulation for DesktopPortalEmulation {
    async fn consume(
        &mut self,
        event: input_event::Event,
        client: EmulationHandle,
    ) -> Result<(), EmulationError> {
        match event {
            Pointer(p) => match p {
                PointerEvent::Motion { time: _, dx, dy } => {
                    let (dx, dy) = (dx * self.pointer_speed, dy * self.pointer_speed);
                    self.proxy
                        .notify_pointer_motion(&self.session, dx, dy, Default::default())
                        .await?;
                }
                PointerEvent::Button {
                    time: _,
                    button,
                    state,
                } => {
                    let state = match state {
                        0 => KeyState::Released,
                        _ => KeyState::Pressed,
                    };
                    self.proxy
                        .notify_pointer_button(
                            &self.session,
                            button as i32,
                            state,
                            Default::default(),
                        )
                        .await?;
                }
                PointerEvent::AxisDiscrete120 { axis, value } => {
                    let (axis, remainder_index) = match axis {
                        0 => (Axis::Vertical, 0),
                        _ => (Axis::Horizontal, 1),
                    };
                    let remainder = self.scroll_remainders.entry(client).or_default();
                    let steps = accumulate_discrete_scroll(&mut remainder[remainder_index], value);
                    if steps != 0 {
                        self.proxy
                            .notify_pointer_axis_discrete(
                                &self.session,
                                axis,
                                steps,
                                Default::default(),
                            )
                            .await?;
                    }
                }
                PointerEvent::Axis {
                    time: _,
                    axis,
                    value,
                } => {
                    let axis = match axis {
                        0 => Axis::Vertical,
                        _ => Axis::Horizontal,
                    };
                    let (dx, dy) = match axis {
                        Axis::Vertical => (0., value),
                        Axis::Horizontal => (value, 0.),
                    };
                    self.proxy
                        .notify_pointer_axis(
                            &self.session,
                            dx,
                            dy,
                            NotifyPointerAxisOptions::default().set_finish(true),
                        )
                        .await?;
                }
            },
            Keyboard(k) => {
                match k {
                    KeyboardEvent::Key {
                        time: _,
                        key,
                        state,
                    } => {
                        let state = match state {
                            0 => KeyState::Released,
                            _ => KeyState::Pressed,
                        };
                        self.proxy
                            .notify_keyboard_keycode(
                                &self.session,
                                key as i32,
                                state,
                                Default::default(),
                            )
                            .await?;
                    }
                    KeyboardEvent::Modifiers { .. } => {
                        // ignore
                    }
                }
            }
        }
        Ok(())
    }

    async fn create(&mut self, client: EmulationHandle) {
        self.scroll_remainders.entry(client).or_default();
    }
    async fn destroy(&mut self, client: EmulationHandle) {
        self.scroll_remainders.remove(&client);
    }
    async fn terminate(&mut self) {
        if let Err(e) = self.session.close().await {
            log::warn!("session.close(): {e}");
        };
        if let Err(e) = self.session.receive_closed().await {
            log::warn!("session.receive_closed(): {e}");
        };
    }
}

impl AsyncDrop for DesktopPortalEmulation {
    #[doc = r" Perform the async cleanup."]
    #[allow(clippy::type_complexity, clippy::type_repetition_in_bounds)]
    fn async_drop<'async_trait>(
        self,
    ) -> ::core::pin::Pin<
        Box<dyn ::core::future::Future<Output = ()> + ::core::marker::Send + 'async_trait>,
    >
    where
        Self: 'async_trait,
    {
        async move {
            let _ = self.session.close().await;
        }
        .boxed()
    }
}

#[cfg(test)]
mod tests {
    use super::{accumulate_discrete_scroll, parse_pointer_speed};

    #[test]
    fn pointer_speed_defaults_to_unchanged_motion() {
        assert_eq!(parse_pointer_speed(None), 1.0);
        for invalid in ["", "fast", "0", "-1", "0.01", "11", "NaN", "inf"] {
            assert_eq!(parse_pointer_speed(Some(invalid)), 1.0, "{invalid:?}");
        }
    }

    #[test]
    fn pointer_speed_accepts_valid_factors() {
        assert_eq!(parse_pointer_speed(Some("0.62")), 0.62);
        assert_eq!(parse_pointer_speed(Some(" 1.5\n")), 1.5);
    }

    #[test]
    fn accumulates_high_resolution_scroll() {
        let mut remainder = 0;
        for _ in 0..7 {
            assert_eq!(accumulate_discrete_scroll(&mut remainder, 15), 0);
        }
        assert_eq!(remainder, 105);
        assert_eq!(accumulate_discrete_scroll(&mut remainder, 15), 1);
        assert_eq!(remainder, 0);
    }

    #[test]
    fn preserves_direction_and_partial_remainder() {
        let mut remainder = 0;
        assert_eq!(accumulate_discrete_scroll(&mut remainder, -60), 0);
        assert_eq!(remainder, -60);
        assert_eq!(accumulate_discrete_scroll(&mut remainder, -60), -1);
        assert_eq!(remainder, 0);
        assert_eq!(accumulate_discrete_scroll(&mut remainder, 240), 2);
        assert_eq!(remainder, 0);
    }

    #[test]
    fn opposite_direction_cancels_unconsumed_delta() {
        let mut remainder = 0;
        assert_eq!(accumulate_discrete_scroll(&mut remainder, 75), 0);
        assert_eq!(accumulate_discrete_scroll(&mut remainder, -75), 0);
        assert_eq!(remainder, 0);
    }
}
