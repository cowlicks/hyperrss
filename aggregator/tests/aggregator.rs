//! An [`Aggregator`] following writers over an isolated local DHT, used as a library.

mod common;

use std::time::Duration;

use common::{ARTWORK_BYTES, Result, UNREACHABLE_FEED_ID, bootstrap_node, writer_of_a_podcast};
use hyperrss::{BlobKey, DhtConfig, Swarm};
use hyperrss_aggregator::{Aggregator, AggregatorError, AggregatorOptions, LastUpdate};

/// Followed feeds are remembered across restarts.
#[tokio::test(flavor = "multi_thread")]
async fn followed_feeds_survive_a_restart() -> Result<()> {
    let bootstrap = bootstrap_node().await?;
    let storage = tempfile::tempdir()?;
    let feed_id = UNREACHABLE_FEED_ID;
    let swarm = || Swarm::new(DhtConfig::default().add_bootstrap_node(bootstrap));
    {
        let aggregator =
            Aggregator::open(storage.path(), swarm().await?, AggregatorOptions::default()).await?;
        assert!(aggregator.follow(feed_id)?);
        assert!(!aggregator.follow(feed_id)?, "following twice is a no-op");
    }

    let reopened =
        Aggregator::open(storage.path(), swarm().await?, AggregatorOptions::default()).await?;
    assert_eq!(reopened.followed_feed_ids(), [feed_id]);
    assert!(matches!(
        reopened.follow("not-a-feed-id"),
        Err(AggregatorError::InvalidFeedId { .. })
    ));
    assert!(reopened.unfollow(feed_id)?);
    assert!(!reopened.unfollow(feed_id)?, "unfollowing twice is a no-op");
    drop(reopened);

    let reopened_again =
        Aggregator::open(storage.path(), swarm().await?, AggregatorOptions::default()).await?;
    assert!(
        reopened_again.followed_feed_ids().is_empty(),
        "the unfollow was saved"
    );
    Ok(())
}

/// While an aggregator has a storage directory open, no other can open it; once it is dropped,
/// one can.
#[tokio::test(flavor = "multi_thread")]
async fn only_one_aggregator_at_a_time_opens_a_storage_directory() -> Result<()> {
    let bootstrap = bootstrap_node().await?;
    let storage = tempfile::tempdir()?;
    let swarm = || Swarm::new(DhtConfig::default().add_bootstrap_node(bootstrap));
    let first =
        Aggregator::open(storage.path(), swarm().await?, AggregatorOptions::default()).await?;

    let second =
        Aggregator::open(storage.path(), swarm().await?, AggregatorOptions::default()).await;
    assert!(
        matches!(second, Err(AggregatorError::StorageInUse { ref path }) if path == storage.path()),
        "{second:?}"
    );

    drop(first);
    Aggregator::open(storage.path(), swarm().await?, AggregatorOptions::default()).await?;
    Ok(())
}

/// A feed of the aggregator's own is followed, the same name gives the same feed, and after a
/// restart the aggregator opens it as a writer again.
#[tokio::test(flavor = "multi_thread")]
async fn an_own_feed_is_followed_and_stays_writable_across_a_restart() -> Result<()> {
    let bootstrap = bootstrap_node().await?;
    let storage = tempfile::tempdir()?;
    let swarm = || Swarm::new(DhtConfig::default().add_bootstrap_node(bootstrap));
    let feed_id = {
        let aggregator =
            Aggregator::open(storage.path(), swarm().await?, AggregatorOptions::default()).await?;
        let (feed_id, writer) = aggregator.create_feed("my feed").await?;
        assert!(writer.is_writer());
        assert_eq!(
            aggregator.followed_feed_ids(),
            std::slice::from_ref(&feed_id)
        );
        let (same_feed_id, _) = aggregator.create_feed("my feed").await?;
        assert_eq!(same_feed_id, feed_id);
        assert_eq!(aggregator.followed_feed_ids().len(), 1);
        assert!(aggregator.feed(&feed_id).await?.is_writer());
        feed_id
    };

    let reopened =
        Aggregator::open(storage.path(), swarm().await?, AggregatorOptions::default()).await?;
    assert_eq!(reopened.followed_feed_ids(), std::slice::from_ref(&feed_id));
    assert!(reopened.feed(&feed_id).await?.is_writer());
    let (feed_id_after_restart, _) = reopened.create_feed("my feed").await?;
    assert_eq!(feed_id_after_restart, feed_id);
    Ok(())
}

/// A refresh fetches each feed's metadata and newest items, a feed that cannot be reached does not
/// hold up the others, and afterwards the list shows what was fetched from local data alone, even
/// with every writer gone.
#[tokio::test(flavor = "multi_thread")]
async fn a_refresh_fetches_every_feed_and_the_list_then_shows_it_offline() -> Result<()> {
    let bootstrap = bootstrap_node().await?;
    let first = writer_of_a_podcast(bootstrap, "First podcast").await?;
    let second = writer_of_a_podcast(bootstrap, "Second podcast").await?;
    let storage = tempfile::tempdir()?;
    let swarm = || Swarm::new(DhtConfig::default().add_bootstrap_node(bootstrap));
    let options = AggregatorOptions {
        open_timeout: Duration::from_secs(10),
        ..AggregatorOptions::default()
    };
    let feed_ids = [
        first.feed_id(),
        second.feed_id(),
        UNREACHABLE_FEED_ID.to_string(),
    ];
    {
        let aggregator = Aggregator::open(storage.path(), swarm().await?, options.clone()).await?;
        for feed_id in &feed_ids {
            aggregator.follow(feed_id)?;
        }
        // Nothing fetched yet: whether a feed could be opened in time or not, there is no summary,
        // and the problem says why.
        for status in aggregator.feed_statuses().await {
            assert_eq!(status.summary, None, "{status:?}");
            assert!(status.problem.is_some(), "{status:?}");
        }

        let statuses = aggregator.refresh_all().await;

        let ids: Vec<&str> = statuses
            .iter()
            .map(|status| status.feed_id.as_str())
            .collect();
        assert_eq!(ids, feed_ids, "in the order they were followed");
        for (status, title) in statuses.iter().zip(["First podcast", "Second podcast"]) {
            let summary = status
                .summary
                .as_ref()
                .unwrap_or_else(|| panic!("{status:?}"));
            assert_eq!(summary.title.as_deref(), Some(title));
            assert_eq!(summary.image, Some(BlobKey::of_blob(ARTWORK_BYTES)));
            let item_titles: Vec<_> = summary
                .recent_items
                .iter()
                .map(|item| item.title.as_deref())
                .collect();
            assert_eq!(item_titles, [Some("Episode 1")]);
            // An open feed learns new lengths in the background, so the listing above may have
            // caught it up before the refresh asked: either way a peer was reached.
            assert!(
                matches!(status.last_update, LastUpdate::Grew | LastUpdate::UpToDate),
                "{status:?}"
            );
            assert!(status.connected_peer_count > 0, "{status:?}");
            assert_eq!(status.problem, None);
        }
        let unreachable = &statuses[2];
        assert_eq!(unreachable.summary, None);
        assert!(unreachable.problem.is_some(), "{unreachable:?}");
    }
    drop((first, second));

    let reopened = Aggregator::open(
        storage.path(),
        swarm().await?,
        AggregatorOptions {
            feed_status_timeout: Duration::from_secs(5),
            ..options
        },
    )
    .await?;
    let statuses = reopened.feed_statuses().await;
    for (status, title) in statuses.iter().zip(["First podcast", "Second podcast"]) {
        let summary = status
            .summary
            .as_ref()
            .unwrap_or_else(|| panic!("{status:?}"));
        assert_eq!(summary.title.as_deref(), Some(title));
        assert_eq!(summary.recent_items.len(), 1);
        assert_eq!(status.connected_peer_count, 0, "every writer is gone");
        assert_eq!(status.last_update, LastUpdate::NotThisSession);
    }
    assert_eq!(statuses[2].summary, None);
    Ok(())
}
