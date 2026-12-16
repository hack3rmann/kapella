use cbor2::async_io::tokio::{read_value, write_value};
use kapella_job_info::{ErrorQuery, ErrorReport, IpcRequest, IpcResponse, RunErrors};
use std::io::{self, IsTerminal};
use tokio::net::UnixStream;

const UNKNOWN: &str = "неизвестно";

fn summary(run: &RunErrors, previous: Option<&RunErrors>) {
    println!(
        "{} · запуск {} · {} успешно · {} с ошибкой",
        run.job, run.run_id, run.done, run.failed
    );
    if run.groups.is_empty() {
        println!("Ошибок нет");
        return;
    }
    println!("Задач  Пример задачи  Воркеры  Ошибка");
    for group in &run.groups {
        if previous.is_some_and(|p| p.groups.contains(group)) {
            continue;
        }
        let workers: Vec<_> = group
            .workers
            .iter()
            .map(|w| w.as_deref().unwrap_or(UNKNOWN))
            .collect();
        println!(
            "{:5}  {:12}  {}  {}",
            group.count,
            group.example,
            workers.join(", "),
            group.reason
        );
    }
}

pub async fn show(ipc: &mut UnixStream, report: ErrorReport, follow: bool) -> io::Result<()> {
    let mut run = match report {
        ErrorReport::NoRuns => {
            println!("Запусков пока нет");
            return Ok(());
        }
        ErrorReport::Item {
            item_id,
            run_id,
            path,
            worker,
            exit_code,
            stderr,
        } => {
            println!(
                "Задача {item_id} · запуск {run_id}\nМодель: {}\nВоркер: {}\nКод завершения: {}\nstderr:",
                path.display(),
                worker.as_deref().unwrap_or(UNKNOWN),
                exit_code.map_or_else(|| UNKNOWN.into(), |v| v.to_string())
            );
            print!("{stderr}");
            return Ok(());
        }
        ErrorReport::Run(run) => run,
    };
    let screen = follow && !run.completed && io::stdout().is_terminal();
    if screen {
        print!("\x1b[2J\x1b[H");
    }
    summary(&run, None);
    while follow && !run.completed {
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        write_value(
            &mut *ipc,
            &IpcRequest::Errors(ErrorQuery::Run(Some(run.run_id))),
        )
        .await
        .map_err(io::Error::other)?;
        let next = match read_value(&mut *ipc).await.map_err(io::Error::other)? {
            IpcResponse::Errors(ErrorReport::Run(next)) => next,
            IpcResponse::Err { message } => return Err(io::Error::other(message)),
            _ => return Err(io::Error::other("expected run error report")),
        };
        if next.failed != run.failed || next.completed || (screen && next.done != run.done) {
            if screen {
                print!("\x1b[2J\x1b[H");
            }
            summary(&next, if screen { None } else { Some(&run) });
        }
        run = next;
    }
    Ok(())
}
