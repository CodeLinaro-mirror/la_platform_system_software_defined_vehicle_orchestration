/*
 * Copyright (C) 2026 The Android Open Source Project
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
//! Implementation of custom modes. It uses RPC server to receive custom mode updates from
//! service bundles, which are then propagated and consumed by the orchestrators through pub/sub.
//! Uses MW generated bundles for RPC and DT.

use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex},
};

use futures::StreamExt;
use lazy_static::lazy_static;
use log::{debug, error, info, warn};
use regex::{Error as RegexError, Regex};
use sdv_mw_rs_com_android_sdv_orchestrator_orchestrator_service_bundle::{
    OrchestratorServiceBundle, PublisherDescriptors, SubscriberDescriptors,
};
use sdv_mw_rs_comms::{Availability, Communicate, Publisher, SubscribeOptions};
use sdv_orch_api_stable::{
    global_custom_modes::GlobalCustomStateChange,
    local_custom_modes::{SetCustomStateRequest, SetCustomStateResponse},
};
use sdv_orchestration_common::{
    fqin::Fqin,
    mode::{Mode, UpdateEvent::StateChange},
};
use sdv_status_rs::{SdvResult, SdvStatus, SdvStatusCode};
use tokio::{
    sync::mpsc::{Receiver, Sender, channel},
    time::Duration,
};
use tokio_util::sync::CancellationToken;
use tracing::event;

use crate::states::states_subscriber_interface::StateUpdateRequest;

lazy_static! {
    /// Custom mode name and value must be a string that can not be longer than 56 characters and
    /// can only contain letters, numbers, dashes, dots and underscores: [a-zA-Z0-9_-.].
    /// We use this regex to validate this condition on custom mode value and name.
    static ref CUSTOM_MODE_VALUE_REGEX: Result<Regex, RegexError> = Regex::new(r"^[\w_\-.]{1,56}$");
}
const POLLING_TIME: Duration = Duration::from_millis(100);

/// Creates an RPC server that listens to custom modes updates and then propagates (and consumes) them
/// with pub/sub. Once a value is received through DT, it forwards the value to the listener.
#[derive(Clone)]
pub(crate) struct CustomModesHandler {
    custom_modes: Arc<Mutex<HashMap<Fqin, HashSet<String>>>>,
    sender: Sender<SetCustomStateRequest>,
}

#[async_trait::async_trait]
impl com_android_sdv_orchestrator_custom_state_service_rpc::Interface for CustomModesHandler {
    async fn SetCustomState(
        &self,
        caller_id: sdv_comms::id::ServiceFqin,
        message: &sdv_orch_api_stable::local_custom_modes::SetCustomStateRequest,
    ) -> sdv_status_rs::SdvResult<sdv_orch_api_stable::local_custom_modes::SetCustomStateResponse>
    {
        info!("RPC custom state server received value {:?}", message);
        event!(
            tracing::Level::INFO,
            "Received custom transition request (through RPC) {}",
            message
        );

        match &*CUSTOM_MODE_VALUE_REGEX {
            Ok(regex) => {
                if !regex.is_match(&message.mode) {
                    error!("Invalid custom mode entered: {:?}.", &message.mode);
                    return Err(SdvStatus::with_message(
                        SdvStatusCode::InvalidArgument,
                        "Invalid custom mode entered.",
                    ));
                }
                if !regex.is_match(&message.value) {
                    error!("Invalid custom state value entered: {:?}.", &message.value);
                    return Err(SdvStatus::with_message(
                        SdvStatusCode::InvalidArgument,
                        "Invalid custom state value entered.",
                    ));
                }
            }
            Err(err) => {
                return Err(SdvStatus::with_message(
                    SdvStatusCode::Internal,
                    format!("Failed to create REGEX to validate custom modes: {err:?}"),
                ));
            }
        }

        if self
            .custom_modes
            .lock()
            .unwrap()
            .get(&Fqin::new(
                caller_id.get_sdv_package_name(),
                caller_id.get_service_bundle_name(),
                "", // We do not store instances in the config because the allowed publishers are per service bundle, not instance.
            ))
            .unwrap_or(&HashSet::new())
            .contains(&message.mode)
        {
            event!(
                tracing::Level::INFO,
                "Sending custom transition request for propagation {}",
                message
            );
            let res = self.sender.send(message.clone()).await;
            if let Err(err) = res {
                error!("Error while propagating custom mode value: {err:?}.");
                return Err(SdvStatus::with_message(
                    SdvStatusCode::Unknown,
                    "Error while processing custom mode value.",
                ));
            } else {
                return Ok(SetCustomStateResponse { ..Default::default() });
            }
        } else {
            error!(
                "Service bundle with name '{}' and package '{}' is not allowed to publish custom mode '{:?}'.",
                caller_id.get_service_bundle_name(),
                caller_id.get_sdv_package_name(),
                message
            );
            return Err(SdvStatus::with_message(
                SdvStatusCode::PermissionDenied,
                "Service bundle is not allowed to publish to the custom mode.",
            ));
        }
    }
}

impl CustomModesHandler {
    /// Creates a new state subscribers with the given orchestrator configuration for reading custom modes
    pub async fn new(
        custom_modes: Arc<Mutex<HashMap<Fqin, HashSet<String>>>>,
        update_sender: Sender<Arc<StateUpdateRequest>>,
        comms: Arc<dyn Communicate>,
    ) -> CustomModesHandler {
        let (sender, receiver) = channel::<SetCustomStateRequest>(1);
        let handler = Self { custom_modes, sender };
        let server: Arc<CustomModesHandler> = Arc::new(handler.clone());
        let orch_bundle = OrchestratorServiceBundle::builder()
            .set_comms(comms.clone())
            .set_server_com_android_sdv_orchestrator_custom_state_service(server)
            .build()
            .await;

        let publisher = sdv_mw_clientlib::create_publisher(
            comms.as_ref(),
            PublisherDescriptors::<GlobalCustomStateChange>::COM_ANDROID_SDV_ORCHESTRATOR_GLOBAL_CUSTOM_STATE_CHANGE_UNIQUE,
        )
        .await;

        let bundle = match orch_bundle {
            Ok(bundle) => Some(bundle),
            Err(err) => {
                error!("Failed to create OrchestratorServiceBundle for custom modes: {err:?}");
                None
            }
        };

        Self::set_up_custom_modes(update_sender, publisher, receiver, comms, POLLING_TIME, bundle)
            .await;

        handler
    }

    #[cfg(test)]
    async fn new_with_publisher(
        custom_modes: Arc<Mutex<HashMap<Fqin, HashSet<String>>>>,
        update_sender: Sender<Arc<StateUpdateRequest>>,
        comms: Arc<dyn Communicate>,
        publisher: SdvResult<Publisher<GlobalCustomStateChange>>,
    ) -> Self {
        let (custom_state_request_sender, custom_state_request_receiver) =
            channel::<SetCustomStateRequest>(1);
        let handler: CustomModesHandler =
            Self { custom_modes, sender: custom_state_request_sender };

        Self::set_up_custom_modes(
            update_sender,
            publisher,
            custom_state_request_receiver,
            comms,
            Duration::ZERO,
            None,
        )
        .await;

        handler
    }

    async fn set_up_custom_modes(
        update_sender: Sender<Arc<StateUpdateRequest>>,
        publisher: SdvResult<Publisher<GlobalCustomStateChange>>,
        receiver: Receiver<SetCustomStateRequest>,
        comms: Arc<dyn Communicate>,
        polling_time: Duration,
        bundle: Option<OrchestratorServiceBundle>,
    ) {
        let comms_clone = comms.clone();
        let is_subscribed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        tokio::spawn(async move {
            subscribe_to_custom_modes(update_sender, comms_clone, is_subscribed, polling_time)
                .await;
        });

        if let Ok(publ) = publisher {
            tokio::spawn(async move {
                wait_for_mode_update(publ, receiver, bundle).await;
            });
        } else if let Err(ref err) = publisher {
            error!("Failed to create publisher for custom modes propagation: {err:?}");
        }
    }
}

async fn wait_for_mode_update(
    publisher: Publisher<GlobalCustomStateChange>,
    mut receiver: Receiver<SetCustomStateRequest>,
    // Hold the OrchestratorServiceBundle to ensure it isn't dropped, keeping its
    // associated RPC server alive.
    _bundle: Option<OrchestratorServiceBundle>,
) {
    while let Some(custom_state_request) = receiver.recv().await {
        event!(
            tracing::Level::INFO,
            "Propagating custom transition request to orchestrators {}",
            custom_state_request
        );
        let res = publisher.publish(&GlobalCustomStateChange {
            name: custom_state_request.mode.to_string(),
            value: custom_state_request.value.to_string(),
            timestamp: custom_state_request.timestamp,
            ..Default::default()
        });
        info!(
            "Propagated custom mode {:?} with value {:?} and with result {:?}",
            custom_state_request.mode, custom_state_request.value, res
        );
    }
}

async fn subscribe_to_custom_modes(
    update_sender: Sender<Arc<StateUpdateRequest>>,
    comms: Arc<dyn Communicate>,
    is_subscribed: Arc<std::sync::atomic::AtomicBool>,
    polling_time: Duration,
) {
    // TODO(b/464275789): Remove polling for custom modes registration once support for subscribing
    // without available publisher is added.
    let descriptor = SubscriberDescriptors::<GlobalCustomStateChange>::COM_ANDROID_SDV_ORCHESTRATOR_GLOBAL_CUSTOM_STATE_CHANGE_UNIQUE;
    let availability_stream_res =
        sdv_mw_clientlib::create_registration_event_stream(comms.as_ref(), descriptor).await;

    match availability_stream_res {
        Ok(mut availability_stream) => {
            while let Some(availability) = availability_stream.next().await {
                if availability == Availability::Available {
                    info!("Global custom mode publisher registered");
                    if !is_subscribed.swap(true, std::sync::atomic::Ordering::SeqCst) {
                        let update_sender_clone = update_sender.clone();
                        let comms_clone = comms.clone();
                        tokio::spawn(async move {
                            loop {
                                let observer_result = sdv_mw_clientlib::create_observer(
                                    comms_clone.as_ref(),
                                    descriptor,
                                    &SubscribeOptions::default(),
                                )
                                .await;
                                match observer_result {
                                    Ok(observer) => {
                                        info!("Successfully subscribed for custom modes");
                                        observe_publications_while_publisher_alive(
                                            observer,
                                            update_sender_clone.clone(),
                                        )
                                        .await;
                                        info!("Custom mode publisher terminated. Retrying...");
                                        tokio::time::sleep(polling_time).await;
                                    }
                                    Err(err) => {
                                        warn!(
                                            "Error subscribing to custom modes globally: {err:?}"
                                        );
                                        tokio::time::sleep(polling_time).await;
                                    }
                                }
                            }
                        });
                    }
                }
            }
        }
        Err(err) => {
            error!("Error initializing availability stream for custom modes: {err:?}");
        }
    }
}

async fn observe_publications_while_publisher_alive(
    mut observer: std::pin::Pin<
        Box<
            dyn futures::stream::Stream<
                    Item = sdv_status_rs::SdvResult<Vec<GlobalCustomStateChange>>,
                > + Send,
        >,
    >,
    update_sender: Sender<Arc<StateUpdateRequest>>,
) {
    while let Some(observer_res) = observer.next().await {
        match observer_res {
            Ok(messages) => {
                debug!("Received new custom mode publication: {messages:?}");
                for message in messages {
                    event!(
                        tracing::Level::INFO,
                        "Processing custom transition request {}",
                        message
                    );
                    let res = update_sender
                        .send(Arc::new(StateUpdateRequest {
                            update_event: StateChange(
                                Mode::Custom(message.name.clone()),
                                message.value.clone(),
                            ),
                            state_notifier: Mutex::new(None),
                            cancel_token: CancellationToken::new(),
                            timestamp: message.timestamp.into_option(),
                        }))
                        .await;
                    if res.is_err() {
                        warn!(
                            "Failed to send custom state update '{}' with value '{}'.",
                            message.name, message.value
                        );
                    }
                }
            }
            Err(err) => {
                error!("Error in new custom mode publication: {:?}", err);
                return;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use com_android_sdv_orchestrator_custom_state_service_rpc::Interface;
    use futures::stream;
    use protobuf::{MessageField, well_known_types::timestamp::Timestamp};
    use sdv_comms::id::ServiceFqin;
    use sdv_mw_rs_comms_mocks::{MockCommunicate, MockPublish};
    use sdv_orchestration_common::mode::Mode::Custom;

    const PACKAGE: &str = "sdv.package.test";
    const BUNDLE: &str = "CustomModeBundle";

    fn get_fqin(instance: &str) -> ServiceFqin {
        ServiceFqin::builder()
            .sdv_vm_name("vm")
            .sdv_package_name(PACKAGE)
            .service_bundle_name(BUNDLE)
            .service_instance_name(instance)
            .build()
            .unwrap()
    }

    fn get_config(mode: String) -> Arc<Mutex<HashMap<Fqin, HashSet<String>>>> {
        let mut config = HashMap::new();
        let mut modes = HashSet::new();
        modes.insert(mode);
        config.insert(Fqin::new(PACKAGE, BUNDLE, ""), modes);
        Arc::new(Mutex::new(config))
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_sending_invalid_custom_mode_name_should_return_error() {
        // GIVEN
        let (publish_tx, subscribe_rx) = tokio::sync::mpsc::unbounded_channel();
        let publisher = get_mock_publisher(publish_tx);
        let mock_comms = get_mock_comms(Some(subscribe_rx));
        let (update_sender, _) = channel::<Arc<StateUpdateRequest>>(1);
        let mode = "$#*&^$".to_string();
        let config = get_config(mode.clone());
        let handler = CustomModesHandler::new_with_publisher(
            config,
            update_sender,
            Arc::new(mock_comms),
            Ok(publisher),
        )
        .await;
        // WHEN
        let result = handler
            .SetCustomState(
                get_fqin("test-invalid-custom-name"),
                &SetCustomStateRequest {
                    mode,
                    value: "TEST".to_string(),
                    timestamp: MessageField::some(Timestamp::now()),
                    ..Default::default()
                },
            )
            .await;
        // THEN
        assert!(result.is_err());
        assert!(result.unwrap_err().status_code() == SdvStatusCode::InvalidArgument);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_sending_invalid_custom_mode_value_should_return_error() {
        // GIVEN
        let (publish_tx, subscribe_rx) = tokio::sync::mpsc::unbounded_channel();
        let publisher = get_mock_publisher(publish_tx);
        let mock_comms = get_mock_comms(Some(subscribe_rx));
        let (update_sender, _) = channel::<Arc<StateUpdateRequest>>(1);
        let mode = "TESTING".to_string();
        let config = get_config(mode.clone());
        let handler = CustomModesHandler::new_with_publisher(
            config,
            update_sender,
            Arc::new(mock_comms),
            Ok(publisher),
        )
        .await;
        // WHEN
        let result = handler
            .SetCustomState(
                get_fqin("test-invalid-custom-value"),
                &SetCustomStateRequest {
                    mode,
                    value: "@#$SD".to_string(),
                    timestamp: MessageField::some(Timestamp::now()),
                    ..Default::default()
                },
            )
            .await;
        // THEN
        assert!(result.is_err());
        assert!(result.unwrap_err().status_code() == SdvStatusCode::InvalidArgument);
    }

    // We consider a bundle to be unauthorized in the orchestrator context if it's trying to publish
    // to custom modes, but it has not been defined in the orch config that it's allowed to publish
    // to that custom mode. For this test, the mode name is UNSUPPORTED_MODE and it has not been
    // configured that the test bundle is authorized to publish to it.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_sending_custom_update_from_unauthorized_bundle_should_return_error() {
        // GIVEN
        let (publish_tx, subscribe_rx) = tokio::sync::mpsc::unbounded_channel();
        let publisher = get_mock_publisher(publish_tx);
        let mock_comms = get_mock_comms(Some(subscribe_rx));
        let (update_sender, _) = channel::<Arc<StateUpdateRequest>>(1);
        let mode = "UNSUPPORTED_MODE".to_string();
        let config = get_config("TESTING".to_string());
        let handler = CustomModesHandler::new_with_publisher(
            config,
            update_sender,
            Arc::new(mock_comms),
            Ok(publisher),
        )
        .await;
        // WHEN
        let result = handler
            .SetCustomState(
                get_fqin("test-unauthorized-bundle"),
                &SetCustomStateRequest {
                    mode,
                    value: "TEST".to_string(),
                    timestamp: MessageField::some(Timestamp::now()),
                    ..Default::default()
                },
            )
            .await;
        // THEN
        assert!(result.is_err());
        assert!(result.unwrap_err().status_code() == SdvStatusCode::PermissionDenied);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_sending_custom_mode_should_succeed_and_propagate_value() {
        // GIVEN
        let (publish_tx, subscribe_rx) = tokio::sync::mpsc::unbounded_channel();
        let publisher = get_mock_publisher(publish_tx);
        let mock_comms = get_mock_comms(Some(subscribe_rx));
        let (update_sender, mut update_receiver) = channel::<Arc<StateUpdateRequest>>(1);
        let mode = "TEST_PROPAGATE".to_string();
        let value = "PROPAGATION".to_string();
        let config = get_config(mode.clone());
        let handler = CustomModesHandler::new_with_publisher(
            config,
            update_sender,
            Arc::new(mock_comms),
            Ok(publisher),
        )
        .await;
        // WHEN a new custom mode is set through RPC
        let result = handler
            .SetCustomState(
                get_fqin("test-propagate-value"),
                &SetCustomStateRequest {
                    mode: mode.clone(),
                    value: value.clone(),
                    timestamp: MessageField::some(Timestamp::now()),
                    ..Default::default()
                },
            )
            .await;
        // THEN the update_receiver should receive the new value
        assert!(result.is_ok());
        let upd = update_receiver.recv().await;
        assert!(upd.is_some());
        let state_update_request = upd.expect("State update request error");
        assert!(state_update_request.update_event == StateChange(Custom(mode), value));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_value_should_not_be_propagated_if_failed_to_get_publication() {
        // GIVEN
        let (update_sender, update_receiver) = channel::<Arc<StateUpdateRequest>>(1);
        let mode = "TEST_NO_OBSERVER".to_string();
        let config = get_config(mode.clone());
        let (publish_tx, publish_rx) = tokio::sync::mpsc::unbounded_channel();
        let publisher = get_mock_publisher(publish_tx);
        let mut publication_recv = tokio_stream::wrappers::UnboundedReceiverStream::new(publish_rx);

        let mut mock_comms = get_mock_comms(None);
        mock_comms
            .expect_create_message_stream()
            .returning(|_, _, _| Err(SdvStatus::new(SdvStatusCode::Unknown)));

        let handler = CustomModesHandler::new_with_publisher(
            config,
            update_sender,
            Arc::new(mock_comms),
            Ok(publisher),
        )
        .await;
        // WHEN a new custom mode is set through RPC
        let result = handler
            .SetCustomState(
                get_fqin("test-propagate-value"),
                &SetCustomStateRequest {
                    mode: mode.clone(),
                    value: "TEST".to_string(),
                    timestamp: MessageField::some(Timestamp::now()),
                    ..Default::default()
                },
            )
            .await;
        assert!(result.is_ok());
        // THEN
        // Wait until the message was published
        publication_recv.next().await;
        // And check that the receiver did not get it
        assert!(update_receiver.is_empty());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_value_should_not_be_propagated_if_failed_to_observe_publication() {
        // GIVEN
        let (update_sender, update_receiver) = channel::<Arc<StateUpdateRequest>>(1);
        let mode = "TEST_FAIL_OBSERVER".to_string();
        let config = get_config(mode.clone());

        let (publish_tx, publish_rx) = tokio::sync::mpsc::unbounded_channel();
        let publisher = get_mock_publisher(publish_tx);
        let mut publication_recv = tokio_stream::wrappers::UnboundedReceiverStream::new(publish_rx);
        let mut mock_comms = get_mock_comms(None);
        mock_comms
            .expect_create_message_stream()
            .returning(move |_, _, _| Err(SdvStatus::new(SdvStatusCode::Unknown)));

        let handler = CustomModesHandler::new_with_publisher(
            config,
            update_sender,
            Arc::new(mock_comms),
            Ok(publisher),
        )
        .await;
        // WHEN a new custom mode is set through RPC
        let result = handler
            .SetCustomState(
                get_fqin("test-propagate-value"),
                &SetCustomStateRequest {
                    mode: mode.clone(),
                    value: "TEST".to_string(),
                    timestamp: MessageField::some(Timestamp::now()),
                    ..Default::default()
                },
            )
            .await;
        assert!(result.is_ok());
        // THEN
        // Wait until the message was published
        publication_recv.next().await;
        // And check that the receiver did not get it
        assert!(update_receiver.is_empty());
    }

    // This test checks that the SetCustomState request fails if the orch service bundle
    // failed to provide the publisher that will propagate custom modes through DT.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_sending_custom_mode_should_fail_if_no_publisher() {
        // GIVEN
        let (update_sender, _) = channel::<Arc<StateUpdateRequest>>(1);
        let mode = "TEST_NO_PUBLISHER".to_string();
        let config = get_config(mode.clone());
        let mock_comms = get_mock_comms(None);

        let handler = CustomModesHandler::new_with_publisher(
            config,
            update_sender,
            Arc::new(mock_comms),
            Err(SdvStatus::new(SdvStatusCode::Unknown)),
        )
        .await;
        // WHEN a new custom mode is set through RPC
        let result = handler
            .SetCustomState(
                get_fqin("test-propagate-value"),
                &SetCustomStateRequest {
                    mode: mode.clone(),
                    value: "TEST".to_string(),
                    timestamp: MessageField::some(Timestamp::now()),
                    ..Default::default()
                },
            )
            .await;
        // THEN the request should fail as there's no custom mode publisher (so the receiver was dropped)
        assert!(result.is_err());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_sending_custom_mode_should_fail_if_no_orch_bundle() {
        // GIVEN
        let (update_sender, _) = channel::<Arc<StateUpdateRequest>>(1);
        let mode = "TEST_NO_BUNDLE".to_string();
        let config = get_config(mode.clone());

        let mock_comms = get_mock_comms(None);

        let handler = CustomModesHandler::new_with_publisher(
            config,
            update_sender,
            Arc::new(mock_comms),
            Err(SdvStatus::new(SdvStatusCode::Unknown)),
        )
        .await;
        // WHEN a new custom mode is set through RPC
        let result = handler
            .SetCustomState(
                get_fqin("test-propagate-value"),
                &SetCustomStateRequest {
                    mode: mode.clone(),
                    value: "TEST".to_string(),
                    timestamp: MessageField::some(Timestamp::now()),
                    ..Default::default()
                },
            )
            .await;
        // THEN the request should fail as there's no orch bundle (so the receiver was dropped)
        assert!(result.is_err());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_should_subscribe_again_if_observer_dropped() {
        // GIVEN
        let (publish_tx1, subscribe_rx1) = tokio::sync::mpsc::unbounded_channel();
        let (_publish_tx2, subscribe_rx2) = tokio::sync::mpsc::unbounded_channel();
        let mut rx1_opt = Some(subscribe_rx1);
        let mut rx2_opt = Some(subscribe_rx2);
        let mut tx1_opt = Some(publish_tx1);

        let publisher = get_mock_publisher(tx1_opt.as_ref().unwrap().clone());
        let mut mock_comms = MockCommunicate::default();

        // We use this channel to notify when the observer is trying to be created
        let (registered_sender, mut registered_recv) = channel::<()>(1);
        let registered_sender_clone = registered_sender.clone();
        // We should have subscribed twice: one initially and one after observed dropped.
        mock_comms.expect_create_message_stream().times(2).returning(move |_, _, _| {
            let registered_sender_clone = registered_sender_clone.clone();
            tokio::spawn(async move {
                let res = registered_sender_clone.send(()).await;
                assert!(res.is_ok());
            });
            let receiver = if let Some(r) = rx1_opt.take() {
                r
            } else {
                rx2_opt.take().expect("create_message_stream called more than twice")
            };
            let receiver_stream = tokio_stream::wrappers::UnboundedReceiverStream::new(receiver);
            let pinned_stream: std::pin::Pin<
                Box<
                    dyn futures::stream::Stream<Item = sdv_status_rs::SdvResult<(u32, Vec<u8>)>>
                        + Send,
                >,
            > = Box::pin(receiver_stream);
            Ok(pinned_stream)
        });

        mock_comms.expect_create_registration_event_stream().returning(|_| {
            let stream = futures::stream::iter(vec![Availability::Available]);
            let pinned_stream: std::pin::Pin<Box<dyn futures::Stream<Item = Availability> + Send>> =
                Box::pin(stream);
            Ok(pinned_stream)
        });

        // Create the handler
        let (update_sender, _) = channel::<Arc<StateUpdateRequest>>(1);
        CustomModesHandler::new_with_publisher(
            Default::default(),
            update_sender,
            Arc::new(mock_comms),
            Ok(publisher),
        )
        .await;

        // We need to wait until the observer was created for the first time to later drop it
        let res = tokio::time::timeout(Duration::from_secs(1), registered_recv.recv())
            .await
            .expect("Timed out waiting for first subscription");
        assert!(res.is_some());

        // WHEN
        // The stream gets closed if we drop all the senders
        drop(tx1_opt.take());

        // THEN we should subscribe again
        let res = tokio::time::timeout(Duration::from_secs(1), registered_recv.recv())
            .await
            .expect("Timed out waiting for re-subscription");
        assert!(res.is_some());
    }

    #[tokio::test]
    async fn test_observe_publications_finishes_on_cancellation() {
        // GIVEN a stream that never ends
        let observer = stream::pending::<SdvResult<Vec<GlobalCustomStateChange>>>();
        let pinned_observer: std::pin::Pin<
            Box<dyn futures::stream::Stream<Item = SdvResult<Vec<GlobalCustomStateChange>>> + Send>,
        > = Box::pin(observer);
        let (update_sender, _) = channel::<Arc<StateUpdateRequest>>(1);
        let handle = tokio::spawn(async move {
            observe_publications_while_publisher_alive(pinned_observer, update_sender).await;
        });
        // Wait a bit to ensure the task is awaiting for the observer
        tokio::time::sleep(Duration::from_millis(10)).await;
        // WHEN aborting the task
        handle.abort();
        // THEN the task should finish observing
        let result = handle.await;
        assert!(result.is_err());
        assert!(result.unwrap_err().is_cancelled());
    }

    fn get_mock_publisher(
        publish_tx: tokio::sync::mpsc::UnboundedSender<SdvResult<(u32, Vec<u8>)>>,
    ) -> Publisher<GlobalCustomStateChange> {
        let publish_tx_clone = publish_tx.clone();
        let mut mock_pub = MockPublish::default();
        mock_pub.expect_publish_messages().returning(move |messages| {
            let message_count = messages.len() as u32;
            let concat: Vec<u8> = messages.iter().flat_map(|arr| arr.iter().copied()).collect();
            let _ = publish_tx_clone.send(Ok((message_count, concat)));
            Ok(())
        });
        Publisher::new(Box::new(mock_pub))
    }

    fn get_mock_comms(
        subscribe_rx: Option<tokio::sync::mpsc::UnboundedReceiver<SdvResult<(u32, Vec<u8>)>>>,
    ) -> MockCommunicate {
        let mut mock_comms = MockCommunicate::default();
        mock_comms.expect_create_registration_event_stream().returning(|_| {
            let stream = futures::stream::iter(vec![Availability::Available]);
            let pinned_stream: std::pin::Pin<Box<dyn futures::Stream<Item = Availability> + Send>> =
                Box::pin(stream);
            Ok(pinned_stream)
        });

        let mut subscribe_rx_opt = subscribe_rx;
        mock_comms.expect_create_message_stream().returning(move |_, _, _| {
            if let Some(receiver) = subscribe_rx_opt.take() {
                let receiver_stream =
                    tokio_stream::wrappers::UnboundedReceiverStream::new(receiver);
                let pinned_stream: std::pin::Pin<
                    Box<
                        dyn futures::stream::Stream<Item = sdv_status_rs::SdvResult<(u32, Vec<u8>)>>
                            + Send,
                    >,
                > = Box::pin(receiver_stream);
                Ok(pinned_stream)
            } else {
                Ok(Box::pin(futures::stream::pending()) as sdv_mw_rs_comms::ByteBuffersStream)
            }
        });
        mock_comms
    }
}
