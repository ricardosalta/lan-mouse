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
    discrete_scroll: DiscreteScrollAccumulator,
}

#[derive(Default)]
struct DiscreteScrollAccumulator {
    remainders: HashMap<EmulationHandle, [i32; 2]>,
}

fn accumulate_discrete_scroll(remainder: &mut i32, value: i32) -> i32 {
    let total = i64::from(*remainder) + i64::from(value);
    let steps = total / 120;
    *remainder = (total % 120) as i32;
    steps as i32
}

impl DiscreteScrollAccumulator {
    fn create(&mut self, client: EmulationHandle) {
        self.remainders.entry(client).or_default();
    }

    fn destroy(&mut self, client: EmulationHandle) {
        self.remainders.remove(&client);
    }

    fn accumulate(&mut self, client: EmulationHandle, axis: u8, value: i32) -> i32 {
        let remainder_index = if axis == 0 { 0 } else { 1 };
        let remainder = self.remainders.entry(client).or_default();
        accumulate_discrete_scroll(&mut remainder[remainder_index], value)
    }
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

        Ok(Self {
            proxy,
            session,
            discrete_scroll: DiscreteScrollAccumulator::default(),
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
                    let axis_kind = match axis {
                        0 => Axis::Vertical,
                        _ => Axis::Horizontal,
                    };
                    let steps = self.discrete_scroll.accumulate(client, axis, value);
                    if steps != 0 {
                        self.proxy
                            .notify_pointer_axis_discrete(
                                &self.session,
                                axis_kind,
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
        self.discrete_scroll.create(client);
    }
    async fn destroy(&mut self, client: EmulationHandle) {
        self.discrete_scroll.destroy(client);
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
    use super::{DiscreteScrollAccumulator, accumulate_discrete_scroll};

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
    fn isolates_clients_and_axes() {
        let mut acc = DiscreteScrollAccumulator::default();
        acc.create(1);
        acc.create(2);
        assert_eq!(acc.accumulate(1, 0, 60), 0);
        assert_eq!(acc.accumulate(1, 1, 75), 0);
        assert_eq!(acc.accumulate(2, 0, 105), 0);
        assert_eq!(acc.accumulate(1, 0, 60), 1);
        assert_eq!(acc.accumulate(1, 1, 45), 1);
        assert_eq!(acc.accumulate(2, 0, 15), 1);
    }

    #[test]
    fn destroy_and_recreate_discards_partial_delta() {
        let mut acc = DiscreteScrollAccumulator::default();
        acc.create(7);
        assert_eq!(acc.accumulate(7, 0, 75), 0);
        acc.destroy(7);
        acc.create(7);
        assert_eq!(acc.accumulate(7, 0, 45), 0);
        assert_eq!(acc.accumulate(7, 0, 75), 1);
    }
}
