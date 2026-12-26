use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use maplit::btreeset;
use openraft::network::v2::RaftNetworkV2;
use openraft::network::RPCOption;
use openraft::network::RaftNetworkFactory;
use openraft::raft::AppendEntriesRequest;
use openraft::raft::VoteRequest;
use openraft::CommittedLeaderId;
use openraft::Config;
use openraft::LogId;
use openraft::ServerState;
use openraft::Vote;
use openraft_memstore::ClientRequest;
use tokio::time::sleep;

use crate::fixtures::ut_harness;
use crate::fixtures::RaftRouter;

/// A leader reverts to follower if a higher vote is seen when append-entries.
#[tracing::instrument]
#[test_harness::test(harness = ut_harness)]
async fn append_sees_higher_vote() -> Result<()> {
    let config = Arc::new(
        Config {
            enable_heartbeat: false,
            enable_elect: false,
            election_timeout_min: 500,
            election_timeout_max: 501,
            ..Default::default()
        }
        .validate()?,
    );

    let mut router = RaftRouter::new(config.clone());

    let log_index = router.new_cluster(btreeset! {0,1}, btreeset! {}).await?;

    tracing::info!(log_index, "--- upgrade vote on node-1");
    {
        // Let leader lease expire
        sleep(Duration::from_millis(800)).await;

        let option = RPCOption::new(Duration::from_millis(1_000));

        let resp = router
            .new_client(1, &())
            .await
            .vote(
                VoteRequest {
                    vote: Vote::new(10, 1),
                    last_log_id: Some(LogId::new(CommittedLeaderId::new(10, 1), 5)),
                },
                option,
            )
            .await?;

        assert!(resp.is_granted_to(&Vote::new(10, 1)));
    }

    // Current state:
    // n0: vote=(1,0)
    // n1: vote=(10,1)
    tracing::info!("--- a write operation will see a higher vote, then the leader revert to follower");
    {
        router.wait(&0, timeout()).state(ServerState::Leader, "node-0 is leader").await?;

        let n0 = router.get_raft_handle(&0)?;
        tokio::spawn(async move {
            let res = n0
                .client_write(ClientRequest {
                    client: "0".to_string(),
                    serial: 1,
                    status: "2".to_string(),
                })
                .await;

            tracing::debug!("--- client_write res: {:?}", res);
        });

        tokio::time::sleep(Duration::from_millis(500)).await;

        router
            .wait(&0, timeout())
            .state(ServerState::Follower, "node-0 becomes follower due to a higher vote")
            .await?;

        router.external_request(0, |st| {
            assert_eq!(&Vote::new(10, 1), st.vote_ref(), "higher vote is stored");
        });
    }

    Ok(())
}

/// An idle leader must learn about a newer vote from a heartbeat alone.
#[tracing::instrument]
#[test_harness::test(harness = ut_harness)]
async fn heartbeat_sees_higher_vote() -> Result<()> {
    let config = Config {
        enable_heartbeat: false,
        enable_elect: false,
        ..Default::default()
    };
    let mut router = RaftRouter::new(Arc::new(config.validate()?));
    router.new_cluster(btreeset! {0,1,2}, btreeset! {}).await?;
    let leader = router.get_raft_handle(&0)?;
    let follower = router.get_raft_handle(&1)?;

    // Only node 1 has heard from the new leader. No client write or read
    // should be needed for node 0 to discover the higher vote.
    let higher = Vote::new_committed(10, 2);
    let reply = follower
        .append_entries(AppendEntriesRequest {
            vote: higher,
            prev_log_id: None,
            entries: vec![],
            leader_commit: None,
        })
        .await?;
    assert!(reply.is_success());
    leader.wait(timeout()).state(ServerState::Leader, "original leader").await?;
    leader.trigger().heartbeat().await?;
    leader
        .wait(timeout())
        .metrics(
            |m| m.state == ServerState::Follower && m.vote == higher && m.last_quorum_acked.is_none(),
            "heartbeat reports the new vote and ends the old leader's lease",
        )
        .await?;
    Ok(())
}

fn timeout() -> Option<Duration> {
    Some(Duration::from_millis(1_000))
}
