use comfy_table::{Attribute, Cell, Color, ContentArrangement, Table, presets::UTF8_NO_BORDERS};
use crossterm::style::Stylize;
use kapella_job_info::{ErrorGroup, ErrorReport, RunErrors};
use std::io::{self, IsTerminal, Write};

const UNKNOWN: &str = "unknown";

fn error_table<'a>(groups: impl Iterator<Item = &'a ErrorGroup>, width: u16, color: bool) -> Table {
    let mut table = Table::new();
    if !color {
        table.force_no_tty();
    }
    table.style_text_only();
    table
        .load_style(UTF8_NO_BORDERS)
        .set_content_arrangement(ContentArrangement::Dynamic)
        .set_width(width)
        .set_header(
            ["Items", "Example item", "Workers", "Error"]
                .map(|h| Cell::new(h).add_attribute(Attribute::Bold)),
        );
    for group in groups {
        let workers = group
            .workers
            .iter()
            .map(|w| w.as_deref().unwrap_or(UNKNOWN))
            .collect::<Vec<_>>()
            .join(", ");
        table.add_row([
            Cell::new(group.count).fg(Color::Red),
            Cell::new(group.example).fg(Color::Cyan),
            Cell::new_owned(workers),
            Cell::new(&group.reason).fg(Color::Yellow),
        ]);
    }
    table
}

fn summary(run: &RunErrors) -> io::Result<()> {
    let color = io::stdout().is_terminal()
        && std::env::var_os("NO_COLOR").is_none()
        && std::env::var_os("TERM").as_deref() != Some(std::ffi::OsStr::new("dumb"));
    let succeeded = format!("{} succeeded", run.done);
    let failed = format!("{} failed", run.failed);
    let mut done_label = succeeded.stylize();
    let mut failed_label = failed.stylize();
    if color && run.done > 0 {
        done_label = done_label.green();
    }
    if color && run.failed > 0 {
        failed_label = failed_label.red().bold();
    }
    writeln!(
        io::stdout().lock(),
        "{} · run {} · {done_label} · {failed_label}",
        run.job,
        run.run_id
    )?;
    if run.groups.is_empty() {
        writeln!(io::stdout().lock(), "No errors")?;
        return Ok(());
    }
    let width = rustix::termios::tcgetwinsize(io::stdout())
        .ok()
        .map(|size| size.ws_col)
        .filter(|width| *width > 0)
        .unwrap_or(100);
    let table = error_table(run.groups.iter(), width, color);
    if !table.is_empty() {
        writeln!(io::stdout().lock(), "{table}")?;
    }
    Ok(())
}

pub fn show(report: ErrorReport) -> io::Result<()> {
    match report {
        ErrorReport::NoRuns => {
            writeln!(io::stdout().lock(), "No runs yet")?;
        }
        ErrorReport::Item {
            item_id,
            run_id,
            path,
            worker,
            exit_code,
            stderr,
        } => {
            writeln!(
                io::stdout().lock(),
                "Item {item_id} · run {run_id}\nInput: {}\nWorker: {}\nExit code: {}\nstderr:",
                path.display(),
                worker.as_deref().unwrap_or(UNKNOWN),
                exit_code.map_or_else(|| UNKNOWN.into(), |v| v.to_string())
            )?;
            write!(io::stdout().lock(), "{stderr}")?;
        }
        ErrorReport::Run(run) => summary(&run)?,
        _ => return Err(io::Error::other("unexpected interactive report")),
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn headers_align_with_wrapped_worker_and_error_cells() {
        let groups = [
            ErrorGroup {
                count: 2,
                example: 2104,
                workers: vec![Some("build-worker-a".into()), Some("build-worker-b".into())],
                reason: "diagnostic failure".into(),
            },
            ErrorGroup {
                count: 71,
                example: 1905,
                workers: vec![None],
                reason: "git clone: Host key verification failed".into(),
            },
        ];
        for width in [60, 80, 120] {
            let output = error_table(groups.iter(), width, false).to_string();
            let separators = |line: &str| {
                line.chars()
                    .enumerate()
                    .filter_map(|(i, c)| (c == '┆').then_some(i))
                    .collect::<Vec<_>>()
            };
            let header = separators(output.lines().next().unwrap());
            assert_eq!(header.len(), 3);
            for line in output.lines() {
                assert!(line.chars().count() <= usize::from(width));
                if line.contains('┆') {
                    assert_eq!(separators(line), header);
                }
            }
            assert!(output.contains("build-worker-a") && output.contains("build-worker-b"));
            assert!(output.contains(UNKNOWN));
        }
    }
}
