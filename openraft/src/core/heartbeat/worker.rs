use std::fmt;
use std::ops::Deref;
use std::sync::Arc;

use futures::FutureExt;

use crate::async_runtime::watch::WatchReceiver;
use crate::async_runtime::MpscUnboundedSender;
use crate::core::heartbeat::event::HeartbeatEvent;
use crate::core::notification::Notification;
use crate::network::v2::RaftNetworkV2;
use crate::network::RPCOption;
use crate::raft::AppendEntriesRequest;
use crate::raft::AppendEntriesResponse;
use crate::type_config::alias::MpscUnboundedSenderOf;
use crate::type_config::alias::OneshotReceiverOf;
use crate::type_config::alias::WatchReceiverOf;
use crate::type_config::TypeConfigExt;
use crate::Config;
use crate::RaftTypeConfig;

/// A dedicate worker sending heartbeat to a specific follower.
pub struct HeartbeatWorker<C, N>
where
    C: RaftTypeConfig,
    N: RaftNetworkV2<C>,
{
    pub(crate) id: C::NodeId,

    /// The receiver will be changed when a new heartbeat is needed to be sent.
    pub(crate) rx: WatchReceiverOf<C, Option<HeartbeatEvent<C>>>,

    pub(crate) network: N,

    pub(crate) target: C::NodeId,

    #[allow(dead_code)]
    pub(crate) node: C::Node,

    pub(crate) config: Arc<Config>,

    /// For sending back result to the [`RaftCore`].
    ///
    /// [`RaftCore`]: crate::core::RaftCore
    pub(crate) tx_notification: MpscUnboundedSenderOf<C, Notification<C>>,
}

impl<C, N> fmt::Display for HeartbeatWorker<C, N>
where
    C: RaftTypeConfig,
    N: RaftNetworkV2<C>,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "HeartbeatWorker(id={}, target={})", self.id, self.target)
    }
}

impl<C, N> HeartbeatWorker<C, N>
where
    C: RaftTypeConfig,
    N: RaftNetworkV2<C>,
{
    pub(crate) async fn run(mut self, mut rx_shutdown: OneshotReceiverOf<C, ()>) {
        loop {
            tracing::debug!("{} is waiting for a new heartbeat event.", self);

            futures::select! {
                _ = (&mut rx_shutdown).fuse() => {
                    tracing::info!("{} is shutdown.", self);
                    return;
                },
                _ = self.rx.changed().fuse() => {},
            }

            let heartbeat: Option<HeartbeatEvent<C>> = *self.rx.borrow_watched();

            // None is the initial value of the WatchReceiver, ignore it.
            let Some(heartbeat) = heartbeat else {
                continue;
            };

            let timeout = self.config.append_entries_rpc_timeout();
            let option = RPCOption::new(timeout);

            let payload = AppendEntriesRequest {
                vote: *heartbeat.session_id.leader_vote.deref(),
                prev_log_id: None,
                leader_commit: heartbeat.committed,
                entries: vec![],
            };

            let res = C::timeout(timeout, self.network.append_entries(payload, option)).await;
            tracing::debug!("{} sent a heartbeat: {}, result: {:?}", self, heartbeat, res);

            // A higher vote rejects this leader. Report it with the original
            // sender vote so RaftCore can discard late replies from old terms.
            let notification = match res {
                Ok(Ok(AppendEntriesResponse::HigherVote(higher))) => Notification::HigherVote {
                    target: self.target,
                    higher,
                    sender_vote: *heartbeat.session_id.vote_ref(),
                },
                Ok(Ok(_)) => Notification::HeartbeatProgress {
                    session_id: heartbeat.session_id,
                    sending_time: heartbeat.time,
                    target: self.target,
                },
                _ => {
                    tracing::warn!("{} failed to send a heartbeat: {:?}", self, res);
                    continue;
                }
            };

            if self.tx_notification.send(notification).is_err() {
                tracing::error!("{} failed to notify RaftCore. quit", self);
                return;
            }
        }
    }
}
