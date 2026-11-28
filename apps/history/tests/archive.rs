mod cases;
mod support;

use std::{collections::BTreeSet, fs, os::unix::fs::PermissionsExt, time::Duration};

use axum::http::StatusCode;
use cooplet_protocol::{EventKind, NodeId, SourceId};
use support::{
    Scratch, TestResult, config, envelopes, export, gaps, history,
    peers::{Hub, Node, page},
    relay::Relay,
    require_success, run_once, start_archive, status, wait_status,
};
use tokio::time::timeout;

#[tokio::test]
async fn real_journals_catch_up_then_stay_live_and_recover_from_http_410() -> TestResult {
    let root = Scratch::new()?;
    let mut node = Node::new(&root.0).await?;
    let hub = Hub::new(&root.0).await?;
    node.message("before-first-archive").await?;
    hub.thread("before-first-hub-archive").await?;

    let db = root.0.join("events.sqlite3");
    let config_path = root.0.join("history.toml");
    config(
        &config_path,
        &db,
        &[
            (&node.id, &node.origin, &node.token_path),
            (&hub.id, &hub.origin, &hub.token_path),
        ],
    )?;
    run_once(&config_path)?;
    let initial_node = page(&node.reader, 0).await?;
    let initial_hub = page(&hub.reader, 0).await?;
    assert!(initial_node.latest_seq > 0 && initial_hub.latest_seq > 0);
    assert!(
        initial_node
            .items
            .iter()
            .any(|e| initial_hub.items.iter().any(|other| other.seq == e.seq))
    );

    node.stop().await?;
    let seeded = node.seed(EventKind::ALL.iter().copied())?;
    node.restart().await?;
    let mut relay = Relay::start(&node.origin).await?;
    config(
        &config_path,
        &db,
        &[
            (&node.id, relay.origin(), &node.token_path),
            (&hub.id, &hub.origin, &hub.token_path),
        ],
    )?;
    let mut archive = start_archive(&config_path, false)?;
    let opening = relay.next().await?;
    assert_eq!(opening.uri.path(), "/v1/events/stream");
    assert_eq!(
        opening.uri.query(),
        Some(format!("after={}", initial_node.latest_seq).as_str())
    );
    assert_eq!(opening.status, StatusCode::OK);
    let baseline = status(&config_path)?;
    assert_eq!(
        baseline
            .sources
            .iter()
            .find(|entry| entry.source_id == node.id)
            .ok_or("Node missing from status")?
            .last_seq,
        initial_node.latest_seq
    );
    opening.release()?;

    let seeded_head = seeded.last().ok_or("empty test corpus")?.seq;
    let caught_up = wait_status(&config_path, &node.id, seeded_head).await?;
    assert_eq!(
        caught_up.event_count as usize,
        initial_node.items.len() + EventKind::ALL.len()
    );
    let captured = export(&db)?;
    assert_eq!(
        captured
            .iter()
            .filter(|event| event.source_id == node.id && event.seq > initial_node.latest_seq)
            .cloned()
            .collect::<Vec<_>>(),
        seeded
    );
    assert_eq!(
        captured
            .iter()
            .filter(|event| event.source_id == hub.id)
            .cloned()
            .collect::<Vec<_>>(),
        initial_hub.items
    );

    node.message("while-subscribed").await?;
    hub.thread("while-hub-subscribed").await?;
    let node_live = page(&node.reader, seeded_head).await?;
    let hub_live = page(&hub.reader, initial_hub.latest_seq).await?;
    assert!(!node_live.items.is_empty() && !hub_live.items.is_empty());
    wait_status(&config_path, &node.id, node_live.latest_seq).await?;
    wait_status(&config_path, &hub.id, hub_live.latest_seq).await?;
    assert!(
        timeout(Duration::from_millis(100), relay.next())
            .await
            .is_err(),
        "Node stream reconnected"
    );

    let captured = export(&db)?;
    let mut expected = initial_hub.items;
    expected.extend(hub_live.items);
    expected.extend(initial_node.items);
    expected.extend(seeded.clone());
    expected.extend(node_live.items);
    assert_eq!(captured, expected);

    check_read_cli(&db, &node.id, &seeded, &root)?;
    let duplicate = history()
        .args(["run", "--once", "--config"])
        .arg(&config_path)
        .output()?;
    assert!(!duplicate.status.success());

    archive.signal("KILL")?;
    assert!(!archive.wait().await?.success());
    let old_head = node_live.latest_seq;
    node.stop().await?;
    let suffix = node.seed([
        EventKind::BlobStored,
        EventKind::BlobDeleted,
        EventKind::WorkflowLog,
    ])?;
    let floor = old_head + 2;
    node.prune_through(floor)?;
    node.restart().await?;
    let mut recovery_relay = Relay::start(&node.origin).await?;
    config(
        &config_path,
        &db,
        &[(&node.id, recovery_relay.origin(), &node.token_path)],
    )?;
    let mut recovery = start_archive(&config_path, false)?;
    let resync = recovery_relay.next().await?;
    assert_eq!(resync.uri.path(), "/v1/events/stream");
    assert_eq!(
        resync.uri.query(),
        Some(format!("after={old_head}").as_str())
    );
    assert_eq!(resync.status, StatusCode::GONE);
    resync.release()?;
    let resumed = recovery_relay.next().await?;
    assert_eq!(resumed.uri.query(), Some(format!("after={floor}").as_str()));
    assert_eq!(resumed.status, StatusCode::OK);
    resumed.release()?;
    let latest = wait_status(&config_path, &node.id, floor + 1).await?;
    assert_eq!(latest.gap_count, 1);
    assert_eq!(
        latest.event_count,
        caught_up.event_count + (old_head - seeded_head) + 1
    );
    assert_eq!(
        gaps(&db)?,
        vec![(old_head + 1, floor, "cursor_pruned".into())]
    );
    expected.push(suffix.last().ok_or("missing retained event")?.clone());
    assert_eq!(export(&db)?, expected);
    recovery.signal("TERM")?;
    assert!(recovery.wait().await?.success());

    config(
        &config_path,
        &db,
        &[(&node.id, &node.origin, &node.token_path)],
    )?;
    run_once(&config_path)?;
    assert_eq!(export(&db)?, expected);
    assert_eq!(gaps(&db)?.len(), 1);
    fs::remove_file(&node.token_path)?;
    let new_id = SourceId::from(NodeId::generate()?);
    config(
        &config_path,
        &db,
        &[(&new_id, "http://127.0.0.1:1", &node.token_path)],
    )?;
    let offline = status(&config_path)?;
    assert_eq!(offline.sources.len(), 3);
    assert_eq!(
        offline
            .sources
            .iter()
            .map(|entry| entry.source_id.clone())
            .collect::<BTreeSet<_>>(),
        BTreeSet::from([node.id.clone(), hub.id.clone(), new_id.clone()])
    );
    let new = offline
        .sources
        .iter()
        .find(|entry| entry.source_id == new_id)
        .ok_or("new source missing")?;
    assert_eq!((new.last_seq, new.event_count, new.gap_count), (0, 0, 0));
    assert!(
        offline
            .sources
            .windows(2)
            .all(|pair| pair[0].source_id < pair[1].source_id)
    );
    Ok(())
}

fn check_read_cli(
    db: &std::path::Path,
    id: &SourceId,
    seeded: &[cooplet_protocol::EventEnvelope],
    root: &Scratch,
) -> TestResult {
    let log = seeded
        .iter()
        .find(|event| event.kind == EventKind::WorkflowLog)
        .ok_or("missing log")?;
    let query = |contains: &str| {
        history()
            .args(["query", "--db"])
            .arg(db)
            .args([
                "--source",
                id.as_str(),
                "--aggregate",
                &log.aggregate_id,
                "--kind",
                "workflow.log",
                "--actor",
                "fixture-actor",
                "--since",
                "2020-01-02T03:04:05-02:00",
                "--contains",
                contains,
                "--limit",
                "1",
            ])
            .output()
    };
    let result = require_success(query("Fixture %_")?)?;
    assert_eq!(envelopes(&result)?, std::slice::from_ref(log));
    assert!(require_success(query("fixture %_")?)?.is_empty());
    let output = root.0.join("export.jsonl");
    let stdout = require_success(
        history()
            .args(["export", "--format", "jsonl", "--db"])
            .arg(db)
            .args([
                "--source",
                id.as_str(),
                "--aggregate",
                &log.aggregate_id,
                "--since",
                "2020-01-02T05:04:05Z",
                "--out",
                "-",
            ])
            .output()?,
    )?;
    require_success(
        history()
            .args(["export", "--format", "jsonl", "--db"])
            .arg(db)
            .args([
                "--source",
                id.as_str(),
                "--aggregate",
                &log.aggregate_id,
                "--since",
                "2020-01-02T05:04:05Z",
                "--out",
            ])
            .arg(&output)
            .output()?,
    )?;
    assert_eq!(fs::metadata(&output)?.permissions().mode() & 0o777, 0o600);
    assert_eq!(fs::read(&output)?, stdout);
    assert_eq!(envelopes(&stdout)?, std::slice::from_ref(log));
    assert!(
        !history()
            .args(["export", "--format", "jsonl", "--db"])
            .arg(db)
            .arg("--out")
            .arg(&output)
            .output()?
            .status
            .success()
    );
    assert_eq!(fs::read(&output)?, stdout);
    Ok(())
}

#[tokio::test]
async fn once_holds_the_first_real_page_head_while_the_node_advances() -> TestResult {
    let root = Scratch::new()?;
    let mut node = Node::new(&root.0).await?;
    node.stop().await?;
    let kinds = EventKind::ALL.iter().copied().cycle().take(101);
    let initial = node.seed(kinds)?;
    node.restart().await?;
    let mut relay = Relay::start(&node.origin).await?;
    let db = root.0.join("events.sqlite3");
    let config_path = root.0.join("history.toml");
    config(
        &config_path,
        &db,
        &[(&node.id, relay.origin(), &node.token_path)],
    )?;
    let mut archive = start_archive(&config_path, true)?;
    let first = relay.next().await?;
    assert_eq!(first.uri.path(), "/v1/events");
    assert_eq!(first.uri.query(), Some("after=0&limit=100"));
    let first_page = first.page.as_ref().ok_or("missing first page")?;
    assert_eq!(first_page.items.len(), 100);
    assert!(first_page.has_more);
    let head = first_page.latest_seq;

    node.message("after-first-snapshot").await?;
    first.release()?;
    let second = relay.next().await?;
    assert_eq!(second.uri.path(), "/v1/events");
    assert!(!second.page.as_ref().ok_or("missing second page")?.has_more);
    let second_page = second.page.as_ref().ok_or("missing second page")?;
    assert!(second_page.latest_seq > head);
    assert!(second_page.items.iter().any(|event| event.seq == head + 1));
    let tail = second_page
        .items
        .iter()
        .filter(|event| event.seq > head)
        .cloned()
        .collect::<Vec<_>>();
    let new_head = second_page.latest_seq;
    second.release()?;
    assert!(archive.wait().await?.success());
    assert_eq!(status(&config_path)?.sources[0].last_seq, head);
    let archived = export(&db)?;
    assert_eq!(
        archived
            .iter()
            .filter(|event| initial.contains(event))
            .count(),
        initial.len()
    );
    assert!(archived.iter().all(|event| event.seq <= head));

    config(
        &config_path,
        &db,
        &[(&node.id, &node.origin, &node.token_path)],
    )?;
    run_once(&config_path)?;
    assert_eq!(status(&config_path)?.sources[0].last_seq, new_head);
    let actual = export(&db)?;
    let mut expected = archived;
    expected.extend(tail);
    assert_eq!(actual, expected);
    assert!(gaps(&db)?.is_empty());
    Ok(())
}
