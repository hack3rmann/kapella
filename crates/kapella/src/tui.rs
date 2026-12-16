use miette::{IntoDiagnostic, WrapErr};
use std::{collections::HashMap, io, time::Duration};

use cbor2::async_io::tokio::{read_value, write_value};
use crossterm::event::{Event, EventStream, KeyCode, KeyEvent, KeyEventKind, KeyModifiers};
use futures_util::StreamExt;
use kapella_job_info::{
    ERROR_PAGE_SIZE, ErrorQuery, ErrorReport, FailedMember, FailureEvent, FeedScope, IpcRequest,
    IpcResponse,
};
use ratatui::style::Stylize;
use ratatui::{
    Frame,
    layout::{Constraint, Layout, Rect},
    style::{Modifier, Style},
    widgets::Paragraph,
};
use tokio::{net::UnixStream, sync::mpsc};

#[derive(Default, PartialEq, Eq)]
enum View {
    #[default]
    Groups,
    Items,
    Workers,
    Log(i64),
}

struct Group {
    run: i64,
    job: String,
    reason: String,
    count: usize,
    workers: Vec<(Option<String>, usize)>,
}

struct Log {
    text: String,
    heading: String,
    width: usize,
    lines: Vec<String>,
    offset: usize,
}

impl Log {
    fn reflow(&mut self, width: usize) {
        if width == self.width {
            return;
        }
        self.width = width;
        self.lines = self
            .text
            .split('\n')
            .flat_map(|line| {
                textwrap::wrap(
                    line,
                    textwrap::Options::new(width).wrap_algorithm(textwrap::WrapAlgorithm::FirstFit),
                )
                .into_iter()
                .map(|line| line.into_owned())
            })
            .collect();
        self.offset = self.offset.min(self.lines.len().saturating_sub(1));
    }
}

#[derive(Default)]
struct Browser {
    scope: Option<FeedScope>,
    cursor: i64,
    poll: bool,
    groups: Vec<Group>,
    index: HashMap<(i64, String), usize>,
    view: View,
    group: usize,
    members: Vec<FailedMember>,
    item: usize,
    worker: usize,
    log: Option<Log>,
    height: usize,
}

impl Browser {
    fn add_event(&mut self, event: FailureEvent) {
        if event.sequence <= self.cursor {
            return;
        }
        self.cursor = event.sequence;
        let key = (event.run, event.reason.clone());
        let index = *self.index.entry(key).or_insert_with(|| {
            self.groups.push(Group {
                run: event.run,
                job: event.job,
                reason: event.reason,
                count: 0,
                workers: vec![],
            });
            self.groups.len() - 1
        });
        let group = &mut self.groups[index];
        group.count += 1;
        if let Some((_, count)) = group.workers.iter_mut().find(|(w, _)| *w == event.worker) {
            *count += 1;
        } else {
            group.workers.push((event.worker, 1));
        }
    }

    fn next_query(&mut self) -> Option<ErrorQuery> {
        if let View::Log(id) = self.view
            && self.log.is_none()
        {
            return Some(ErrorQuery::Item(id));
        }
        if self.view == View::Items {
            let group = &self.groups[self.group];
            if self.members.len() < group.count {
                return Some(ErrorQuery::GroupPage {
                    run: group.run,
                    reason: group.reason.clone(),
                    after: self.members.last().map_or(0, |m| m.sequence),
                });
            }
        }
        if self.poll
            && let Some(scope) = &self.scope
        {
            self.poll = false;
            return Some(ErrorQuery::FeedPage {
                scope: scope.clone(),
                after: self.cursor,
            });
        }
        None
    }

    fn receive(&mut self, query: ErrorQuery, report: ErrorReport) -> io::Result<()> {
        match (query, report) {
            (ErrorQuery::OpenFeed(_), ErrorReport::FeedOpened(scope)) => {
                self.scope = Some(scope);
                self.poll = true;
            }
            (ErrorQuery::FeedPage { .. }, ErrorReport::Events(events)) => {
                self.poll |= events.len() == ERROR_PAGE_SIZE;
                for event in events {
                    self.add_event(event);
                }
            }
            (ErrorQuery::GroupPage { run, reason, after }, ErrorReport::Members(rows)) => {
                if self.view != View::Groups
                    && self.groups[self.group].run == run
                    && self.groups[self.group].reason == reason
                    && self.members.last().map_or(0, |m| m.sequence) == after
                {
                    if rows.is_empty() && self.members.len() < self.groups[self.group].count {
                        return Err(io::Error::other(
                            "failure group changed while reading items",
                        ));
                    }
                    self.members.extend(rows);
                }
            }
            (
                ErrorQuery::Item(id),
                ErrorReport::Item {
                    item_id,
                    run_id,
                    path,
                    worker,
                    exit_code,
                    stderr,
                },
            ) if id == item_id => {
                if self.view == View::Log(id) {
                    self.log = Some(Log {
                        heading: format!(
                            "Run {run_id} · Item {id} · {} · Exit {}\n{}",
                            worker.as_deref().unwrap_or("unknown"),
                            exit_code.map_or_else(|| "unknown".into(), |c| c.to_string()),
                            path.display()
                        ),
                        text: stderr,
                        width: 0,
                        lines: vec![],
                        offset: 0,
                    });
                }
            }
            _ => return Err(io::Error::other("unexpected error browser response")),
        }
        Ok(())
    }

    fn key(&mut self, key: KeyEvent) -> bool {
        use KeyCode::*;
        if key.kind == KeyEventKind::Release {
            return true;
        }
        if key.code == Char('q')
            || (key.code == Char('c') && key.modifiers.contains(KeyModifiers::CONTROL))
        {
            return false;
        }
        match key.code {
            Esc => match self.view {
                View::Log(_) => {
                    self.view = View::Items;
                    self.log = None;
                }
                View::Items | View::Workers => self.view = View::Groups,
                View::Groups => return false,
            },
            Enter if self.view == View::Groups && !self.groups.is_empty() => {
                self.members.clear();
                self.item = 0;
                self.worker = 0;
                self.view = View::Items;
            }
            Enter if self.view == View::Items => {
                if let Some(m) = self.members.get(self.item) {
                    self.view = View::Log(m.id);
                }
            }
            Tab | BackTab if self.view == View::Items => self.view = View::Workers,
            Tab | BackTab if self.view == View::Workers => self.view = View::Items,
            Up | Down | PageUp | PageDown | Home | End => {
                let (i, len) = match self.view {
                    View::Groups => (&mut self.group, self.groups.len()),
                    View::Items => (&mut self.item, self.members.len()),
                    View::Workers => (&mut self.worker, self.groups[self.group].workers.len()),
                    View::Log(_) => match self.log.as_mut() {
                        Some(log) => (&mut log.offset, log.lines.len()),
                        None => return true,
                    },
                };
                *i = match key.code {
                    Up => i.saturating_sub(1),
                    Down => i.saturating_add(1),
                    PageUp => i.saturating_sub(self.height),
                    PageDown => i.saturating_add(self.height),
                    Home => 0,
                    _ => usize::MAX,
                }
                .min(len.saturating_sub(1));
            }
            _ => {}
        }
        true
    }

    fn draw(&mut self, f: &mut Frame) {
        let title = match self.view {
            View::Groups => match &self.scope {
                Some(scope) if scope.newer_than.is_none() => {
                    format!("Failures · Run {}", scope.initial_runs[0])
                }
                _ => "Failures · Live".into(),
            },
            _ => {
                let g = &self.groups[self.group];
                format!("{} · Run {} · {}", g.job, g.run, g.reason)
            }
        };
        let [head, body, foot] = Layout::vertical([
            Constraint::Length(1),
            Constraint::Min(1),
            Constraint::Length(1),
        ])
        .areas(f.area());
        f.render_widget(Paragraph::new(title).bold(), head);
        self.height = usize::from(body.height).saturating_sub(1).max(1);
        let hint = match self.view {
            View::Groups => {
                rows(
                    f,
                    body,
                    "Items   Run / Job   ·   Error",
                    self.groups.len(),
                    self.group,
                    |i| {
                        let g = &self.groups[i];
                        format!("{:5}   {} / {}   ·   {}", g.count, g.run, g.job, g.reason)
                    },
                );
                if self.groups.is_empty() {
                    f.render_widget(
                        Paragraph::new(if self.scope.is_some() {
                            "No errors"
                        } else {
                            "Loading…"
                        }),
                        body,
                    );
                }
                "↑↓ Select   Enter Open group   q Quit"
            }
            View::Items => {
                rows(
                    f,
                    body,
                    "Items   |   Workers      ·      Item / Worker / Input",
                    self.members.len(),
                    self.item,
                    |i| {
                        let m = &self.members[i];
                        format!(
                            "{}   {}   {}",
                            m.id,
                            m.worker.as_deref().unwrap_or("unknown"),
                            m.path.display()
                        )
                    },
                );
                "↑↓ Select   Enter stderr   Tab Workers   Esc Back   q Quit"
            }
            View::Workers => {
                let workers = &self.groups[self.group].workers;
                rows(
                    f,
                    body,
                    "Workers   |   Items      ·      Worker / Failed items",
                    workers.len(),
                    self.worker,
                    |i| {
                        let (name, count) = &workers[i];
                        format!("{}   {count}", name.as_deref().unwrap_or("unknown"))
                    },
                );
                "↑↓ Select   Tab Items   Esc Back   q Quit"
            }
            View::Log(_) => {
                if let Some(log) = &mut self.log {
                    let width = usize::from(body.width).max(1);
                    let heading = textwrap::fill(&log.heading, width);
                    let n = heading
                        .lines()
                        .count()
                        .min(usize::from(body.height.saturating_sub(1)))
                        as u16;
                    let [hdr, area] =
                        Layout::vertical([Constraint::Length(n), Constraint::Min(1)]).areas(body);
                    f.render_widget(Paragraph::new(heading), hdr);
                    log.reflow(width);
                    self.height = usize::from(area.height).max(1);
                    let end = (log.offset + self.height).min(log.lines.len());
                    f.render_widget(Paragraph::new(log.lines[log.offset..end].join("\n")), area);
                } else {
                    f.render_widget(Paragraph::new("Loading stderr…"), body);
                }
                "↑↓ Scroll   PgUp/PgDn Page   Esc Back   q Quit"
            }
        };
        f.render_widget(Paragraph::new(hint), foot);
    }
}

fn rows(
    f: &mut Frame,
    area: Rect,
    header: &str,
    len: usize,
    selected: usize,
    line: impl Fn(usize) -> String,
) {
    let [hdr, list] = Layout::vertical([Constraint::Length(1), Constraint::Min(0)]).areas(area);
    f.render_widget(Paragraph::new(header).underlined(), hdr);
    let height = usize::from(list.height);
    let first = selected.saturating_add(1).saturating_sub(height);
    for (offset, i) in (first..len).take(height).enumerate() {
        let style = if i == selected {
            Style::default().add_modifier(Modifier::REVERSED)
        } else {
            Style::default()
        };
        f.render_widget(
            Paragraph::new(line(i)).style(style),
            Rect::new(list.x, list.y + offset as u16, list.width, 1),
        );
    }
}

async fn exchange(ipc: &mut UnixStream, query: &ErrorQuery) -> miette::Result<ErrorReport> {
    write_value(&mut *ipc, &IpcRequest::Errors(query.clone()))
        .await
        .into_diagnostic()
        .wrap_err("cannot send IPC request")?;
    match read_value(ipc)
        .await
        .into_diagnostic()
        .wrap_err("cannot read IPC response")?
    {
        IpcResponse::Errors(report) => Ok(report),
        IpcResponse::Err {
            message,
            diagnostic,
        } => Err(crate::diagnostic::remote(message, diagnostic)),
        _ => Err(miette::miette!("unexpected IPC response")),
    }
}

pub async fn run(mut ipc: UnixStream, open: ErrorQuery) -> miette::Result<()> {
    let mut terminal = ratatui::try_init()
        .inspect_err(|_| {
            let _ = ratatui::try_restore();
        })
        .into_diagnostic()
        .wrap_err("cannot initialize the terminal")?;
    let result = async {
        let (send, mut queries) = mpsc::channel::<ErrorQuery>(1);
        let (respond, mut replies) = mpsc::channel(1);
        let client = async move {
            while let Some(query) = queries.recv().await {
                let report = exchange(&mut ipc, &query).await?;
                if respond.send((query, report)).await.is_err() {
                    break;
                }
            }
            Ok(())
        };
        tokio::pin!(client);
        send.try_send(open).into_diagnostic()?;
        let mut busy = true;
        let mut tick = tokio::time::interval(Duration::from_secs(1));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut events = EventStream::new();
        let mut app = Browser::default();
        loop {
            terminal.draw(|f| app.draw(f)).into_diagnostic()?;
            if !busy && let Some(query) = app.next_query() {
                send.try_send(query).into_diagnostic()?;
                busy = true;
            }
            tokio::select! {
                result = &mut client => return result,
                event = events.next() => match event.transpose().into_diagnostic()? {
                    Some(Event::Key(key)) if !app.key(key) => break,
                    None => break,
                    _ => {}
                },
                Some((query, report)) = replies.recv() => {
                    busy = false;
                    app.receive(query, report).into_diagnostic()?;
                }
                _ = tick.tick() => app.poll = true,

            }
        }
        Ok(())
    }
    .await;
    result.and(ratatui::try_restore().into_diagnostic())
}

#[cfg(test)]
mod tests {
    use super::*;
    use ratatui::{Terminal, backend::TestBackend};

    #[test]
    fn new_events_preserve_group_order_and_log_position() {
        let mut app = Browser::default();
        for (sequence, run, reason) in [(1, 1, "A"), (2, 1, "B"), (3, 1, "A"), (4, 2, "A")] {
            app.add_event(FailureEvent {
                sequence,
                run,
                job: "job".into(),
                reason: reason.into(),
                worker: None,
            });
        }
        assert_eq!(
            app.groups.iter().map(|g| g.count).collect::<Vec<_>>(),
            [2, 1, 1]
        );
        app.key(KeyCode::Enter.into());
        app.key(KeyCode::Tab.into());
        assert!(app.view == View::Workers);
        app.key(KeyCode::Tab.into());
        app.members.push(FailedMember {
            sequence: 1,
            id: 15,
            path: "model".into(),
            worker: None,
        });
        app.key(KeyCode::Enter.into());
        let report = ErrorReport::Item {
            item_id: 15,
            run_id: 1,
            path: "model".into(),
            worker: None,
            exit_code: Some(42),
            stderr: format!(
                "{}\nthe end",
                "long line that needs to wrap\n".repeat(70_000)
            ),
        };
        app.receive(ErrorQuery::Item(15), report).unwrap();
        let mut terminal = Terminal::new(TestBackend::new(18, 9)).unwrap();
        terminal.draw(|f| app.draw(f)).unwrap();
        app.key(KeyCode::End.into());
        let offset = app.log.as_ref().unwrap().offset;
        assert!(offset > 65_535);
        app.add_event(FailureEvent {
            sequence: 5,
            run: 2,
            job: "job".into(),
            reason: "A".into(),
            worker: None,
        });
        terminal.draw(|f| app.draw(f)).unwrap();
        assert_eq!(app.log.as_ref().unwrap().lines[offset], "the end");
        assert_eq!(app.log.as_ref().unwrap().offset, offset);
        app.key(KeyCode::Esc.into());
        assert!(app.view == View::Items);
    }
}
