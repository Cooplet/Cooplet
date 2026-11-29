use cooplet_client::api_path;
use cooplet_protocol::{NodeId, ParticipantId, ParticipantKind, RunId};
use serde_json::{Value, json};

use crate::{
    app::App,
    mutation::{Kind, Mutation},
    source::{Catalog, Source, Target},
    store::{self, BindingStatus, BotState, Phase},
};

pub const HELP: &str = "Use /status to see available agents and threads.\n\
    Use /use <name> to select a target for new messages. Reply to a bot message to follow its original route.\n\
    In a new private topic, use /bind <name>.\n\
    /new <client|template> [name] [node] [dir]\n\
    /stop [agent|run_id] [node]\n\
    /workflow run <name> [node] [dir]";

pub fn parse(input: &str) -> Result<Vec<String>, &'static str> {
    let mut args = Vec::new();
    let mut word = String::new();
    let mut quote = None;
    let mut started = false;
    for character in input.chars() {
        if let Some(expected) = quote {
            if character == expected {
                quote = None;
            } else {
                word.push(character);
            }
            continue;
        }
        match character {
            '\'' | '"' => {
                quote = Some(character);
                started = true;
            }
            character if character.is_whitespace() => {
                if started {
                    args.push(std::mem::take(&mut word));
                    started = false;
                }
            }
            character => {
                word.push(character);
                started = true;
            }
        }
    }
    if quote.is_some() {
        return Err("A quote was left open.");
    }
    if started {
        args.push(word);
    }
    Ok(args)
}

pub fn management(
    source: &Source,
    catalog: &Catalog,
    state: &BotState,
    target: Option<&Target>,
    command: &str,
    args: &[String],
) -> Result<(String, Mutation), super::pending::NoticeBody> {
    if !catalog.manage {
        return Err("This action requires a Hub bearer with manage scope.".into());
    }
    match command {
        "new" => {
            let [client, rest @ ..] = args else {
                return Err("Usage: /new <client|template> [name] [node] [dir]".into());
            };
            if rest.len() > 3 {
                return Err("Usage: /new <client|template> [name] [node] [dir]".into());
            }
            let (node_arg, explicit_dir) = node_and_dir(&rest[rest.len().min(1)..]);
            let node = resolve_node(catalog, target, node_arg)?;
            let dir = resolve_dir(source, catalog, target, &node, explicit_dir)?;
            let (field, value) = if let Some(value) = client.strip_prefix("client:") {
                ("client_kind", value)
            } else if let Some(value) = client.strip_prefix("template:") {
                ("template_id", value)
            } else if matches!(client.as_str(), "codex" | "agy" | "pi") {
                ("client_kind", client.as_str())
            } else {
                ("template_id", client.as_str())
            };
            if value.is_empty() {
                return Err("Supply a client kind or template name.".into());
            }
            let mut payload = json!({ "workspace_dir": dir });
            payload[field] = json!(value);
            if let Some(name) = rest.first().filter(|name| !name.is_empty()) {
                payload["name"] = json!(name);
            }
            route_node(source, &mut payload, Some(&node));
            Ok((
                format!("Start agent {value}"),
                Mutation {
                    path: "/v1/agents".to_owned(),
                    payload,
                    kind: Kind::NewAgent { node },
                },
            ))
        }
        "workflow" => {
            let [verb, name, rest @ ..] = args else {
                return Err("Usage: /workflow run <name> [node] [dir]".into());
            };
            if verb != "run" || name.is_empty() || rest.len() > 2 {
                return Err("Usage: /workflow run <name> [node] [dir]".into());
            }
            let (node_arg, explicit_dir) = node_and_dir(rest);
            let node = resolve_node(catalog, target, node_arg)?;
            let dir = resolve_dir(source, catalog, target, &node, explicit_dir)?;
            let mut payload = json!({ "workflow_name": name, "workspace_dir": dir, "params": {} });
            route_node(source, &mut payload, Some(&node));
            Ok((
                format!("Run workflow {name}"),
                Mutation {
                    path: "/v1/workflows/runs".to_owned(),
                    payload,
                    kind: Kind::StartRun { node },
                },
            ))
        }
        "stop" => {
            if let Some(run) = args.first().and_then(|arg| arg.parse::<RunId>().ok()) {
                if args.len() > 2 {
                    return Err("Usage: /stop <run_id> [node]".into());
                }
                let known = state.runs.get(&run).map(|route| &route.node);
                let node = if let Some(explicit) = args.get(1) {
                    let explicit = resolve_node(catalog, None, Some(explicit))?;
                    if known.is_some_and(|node| *node != explicit) {
                        return Err("That run belongs to a different Node.".into());
                    }
                    explicit
                } else if let Some(known) = known {
                    resolve_node(catalog, None, Some(known.as_str()))?
                } else {
                    resolve_node(catalog, target, None)?
                };
                let mut payload = json!({});
                route_node(source, &mut payload, Some(&node));
                return Ok((
                    format!("Cancel {run}"),
                    Mutation {
                        path: api_path(&["workflows", "runs", run.as_str(), "cancel"])
                            .map_err(|_| "Invalid run ID.".to_owned())?,
                        payload,
                        kind: Kind::StopRun { id: run },
                    },
                ));
            }
            if args.len() > 1 {
                return Err("Usage: /stop [agent|run_id] [node]".into());
            }
            let requested = args
                .first()
                .map(|name| {
                    catalog
                        .resolve(name)
                        .map_err(|_| super::CatalogView::TargetChoices { name: name.clone() })
                })
                .transpose()?;
            let target = requested
                .as_ref()
                .or(target)
                .ok_or_else(|| "Choose an agent with /use or supply its name.".to_owned())?;
            let Target::Participant { node, id } = target else {
                return Err("Select an agent to stop it.".into());
            };
            if !catalog.selectable(target) {
                return Err("This agent is no longer available.".into());
            }
            let id: ParticipantId = id.parse().map_err(|_| "Invalid agent ID.".to_owned())?;
            let mut payload = json!({});
            route_node(source, &mut payload, node.as_ref());
            Ok((
                format!(
                    "Stop {}",
                    catalog.label(target).unwrap_or_else(|| id.to_string())
                ),
                Mutation {
                    path: api_path(&["agents", id.as_str(), "stop"])
                        .map_err(|_| "Invalid agent ID.".to_owned())?,
                    payload,
                    kind: Kind::StopAgent { id },
                },
            ))
        }
        _ => Err(HELP.into()),
    }
}

pub fn route_node(source: &Source, payload: &mut Value, node: Option<&NodeId>) {
    if source.is_hub()
        && let Some(node) = node
    {
        payload["target_node_id"] = json!(node);
    }
}

fn node_and_dir(args: &[String]) -> (Option<&str>, Option<&str>) {
    match args {
        [only] if only.starts_with('/') || only.starts_with('.') => (None, Some(only)),
        [node, dir] => (Some(node), Some(dir)),
        [node] => (Some(node), None),
        _ => (None, None),
    }
}

fn resolve_node(
    catalog: &Catalog,
    target: Option<&Target>,
    explicit: Option<&str>,
) -> Result<NodeId, String> {
    let mut nodes = catalog.nodes.iter().filter(|node| node.status == "online");
    if let Some(name) = explicit {
        let mut matching =
            nodes.filter(|node| node.node_id.as_str() == name || node.display_name == name);
        let first = matching
            .next()
            .ok_or_else(|| "No visible online Node matches that name.".to_owned())?;
        if matching.next().is_some() {
            return Err(
                "That Node name is ambiguous. Use its ID from /status --verbose.".to_owned(),
            );
        }
        return Ok(first.node_id.clone());
    }
    if let Some(Target::Participant {
        node: Some(node), ..
    }) = target
    {
        return nodes
            .find(|candidate| candidate.node_id == *node)
            .map(|node| node.node_id.clone())
            .ok_or_else(|| {
                "The selected agent's Node is offline. Specify an online Node.".to_owned()
            });
    }
    let first = nodes
        .next()
        .ok_or_else(|| "No permitted Node is online.".to_owned())?;
    if nodes.next().is_some() {
        return Err("Multiple Nodes are online. Specify a Node from /status.".to_owned());
    }
    Ok(first.node_id.clone())
}

fn resolve_dir<'a>(
    source: &'a Source,
    catalog: &'a Catalog,
    target: Option<&Target>,
    node: &NodeId,
    dir: Option<&'a str>,
) -> Result<&'a str, String> {
    let inherited = target
        .and_then(|target| catalog.participant(target))
        .filter(|p| {
            p.kind == ParticipantKind::Agent
                && p.node_id
                    .as_ref()
                    .map_or(!source.is_hub(), |candidate| candidate == node)
        })
        .and_then(|p| p.workspace_dir.as_deref());
    dir.or(inherited).or_else(|| source.workspace(node)).filter(|dir| !dir.is_empty())
        .ok_or_else(|| "Specify a workspace directory on the chosen Node, for example /workflow run review /work/project.".to_owned())
}

pub async fn status(
    app: &App,
    state: &BotState,
    catalog: Option<&Catalog>,
    target: Option<&Target>,
    verbose: bool,
    in_topic: bool,
) -> crate::Result<String> {
    let (work, indeterminate_cards) = app
        .store
        .tx(|tx| {
            Ok((
                store::cursor(tx)?.pending,
                store::cards(tx)?
                    .into_iter()
                    .filter(|card| card.ui_unknown)
                    .count(),
            ))
        })
        .await?;
    let mut lines = Vec::new();
    if state.blocked {
        lines.push("Delivery paused. Send /start to resume.".to_owned());
    }
    if let Some(work) = work.filter(|work| work.phase == Phase::Unknown) {
        let address = work.address();
        lines.push(format!("Telegram delivery outcome unknown for {address}, part {}.\nCheck the chat, then use /status ack {address} to resume.", work.position + 1));
    }
    for update in &state.retained_unknowns {
        lines.push(format!(
            "Update {} — {} ({})\n/status ack update {}",
            update.id, update.label, update.stage, update.id
        ));
    }
    if verbose {
        lines.push(format!("Source: {}", app.source.id));
        if indeterminate_cards != 0 {
            lines.push(format!(
                "Question cards with uncertain visual state: {indeterminate_cards}"
            ));
        }
    }
    let Some(catalog) = catalog else {
        lines.push("Cooplet is unavailable. Check the source and bearer.".to_owned());
        return Ok(lines.join("\n"));
    };
    if let Some(target) = target
        && let Some(label) = catalog.label(target)
    {
        lines.push(format!("Selected — {label}"));
    }
    let filter = target.filter(|_| in_topic && !verbose);
    if filter.is_none() {
        for node in &catalog.nodes {
            let id = if verbose {
                format!(" · {}", node.node_id)
            } else {
                String::new()
            };
            lines.push(format!("{} — {}{id}", node.display_name, node.status));
        }
    }
    for p in &catalog.participants {
        let agent = p.target();
        if !catalog.selectable(&agent) || filter.is_some_and(|target| *target != agent) {
            continue;
        }
        let node = p
            .node_id
            .as_ref()
            .and_then(|id| catalog.node(id))
            .map(|node| format!(" ({})", node.display_name))
            .unwrap_or_default();
        let id = if verbose {
            format!(" · {}", agent.key())
        } else {
            String::new()
        };
        let status = p.state.as_str().replace('_', " ");
        lines.push(format!("{}{node} — {status}{id}", p.name));
    }
    for thread in &catalog.threads {
        let thread_target = Target::Thread {
            id: thread.thread_id.clone(),
        };
        if filter.is_some_and(|target| *target != thread_target) {
            continue;
        }
        let id = if verbose {
            format!(" · {}", thread.thread_id)
        } else {
            String::new()
        };
        lines.push(format!(
            "#{} — {}{id}",
            thread.title,
            thread.status.as_str()
        ));
    }
    if lines.is_empty() {
        lines.push("No visible agents or threads. Use /new to start an agent.".to_owned());
    }
    Ok(lines.join("\n"))
}

pub fn select(
    conn: &rusqlite::Connection,
    state: &mut BotState,
    target: &Target,
    chat: i64,
    topic: Option<i64>,
) -> crate::Result<&'static str> {
    if let Some(topic) = topic {
        if store::topic_target(conn, chat, topic)?.is_some_and(|current| current != *target)
            || store::binding(conn, target)?
                .is_some_and(|existing| existing.topic.is_some_and(|id| id != topic))
        {
            return Ok("This topic or target already has a different binding.");
        }
        store::set_binding(conn, target, chat, Some(topic), BindingStatus::Active)?;
        return Ok("Topic bound.");
    }
    if store::binding(conn, target)?.is_none() {
        store::set_binding(conn, target, chat, None, BindingStatus::Active)?;
    }
    state.active_target = Some(target.clone());
    Ok("Target selected.")
}
