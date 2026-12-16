use super::{Result, Store, StoreError};
use kapella_job_info::{ErrorGroup, ErrorQuery, ErrorReport, RunErrors};
use sqlx::{Row, Sqlite, Transaction};
use std::collections::BTreeMap;

pub(super) fn failure_reason(stderr: &str, exit_code: Option<i32>) -> String {
    let lines = || {
        stderr
            .lines()
            .map(str::trim)
            .filter(|line| !line.is_empty())
    };
    let reason = if let Some(line) =
        lines().find_map(|line| line.strip_prefix("failed to unpack outputs in "))
    {
        format!(
            "failed to unpack outputs: {}",
            line.split_once(": ").map_or(line, |(_, why)| why)
        )
    } else if lines().any(|line| line.contains("Host key verification failed")) {
        if stderr.contains("Cloning into")
            || stderr.contains("Клонирование в")
            || stderr.contains("git clone")
        {
            "git clone: Host key verification failed".into()
        } else {
            "SSH: Host key verification failed".into()
        }
    } else if let Some(line) = lines().find_map(|line| line.split_once("internal compiler error:"))
    {
        format!("GCC: internal compiler error: {}", line.1.trim())
    } else if let Some(line) = lines()
        .find(|line| line.contains("error:") || line.starts_with("fatal:"))
        .or_else(|| lines().next())
    {
        line.to_owned()
    } else {
        match exit_code {
            Some(0) => "Отсутствуют объявленные результаты".into(),
            Some(code) => format!("Код завершения {code}, stderr пуст"),
            None => "Причина неизвестна".into(),
        }
    };
    reason
        .chars()
        .filter(|ch| !ch.is_control())
        .take(300)
        .collect()
}

pub(super) async fn migrate(tx: &mut Transaction<'_, Sqlite>) -> Result<()> {
    let columns: Vec<String> = sqlx::query_scalar("SELECT name FROM pragma_table_info('items')")
        .fetch_all(&mut **tx)
        .await?;
    if !columns.iter().any(|c| c == "worker_name") {
        sqlx::query("ALTER TABLE items ADD COLUMN worker_name TEXT")
            .execute(&mut **tx)
            .await?;
    }
    if !columns.iter().any(|c| c == "failure_reason") {
        sqlx::query("ALTER TABLE items ADD COLUMN failure_reason TEXT")
            .execute(&mut **tx)
            .await?;
    }
    sqlx::query("CREATE INDEX IF NOT EXISTS items_run_errors ON items(job_id,status,failure_reason,worker_name)").execute(&mut **tx).await?;
    let mut last_id = 0i64;
    loop {
        let batch = sqlx::query("SELECT id, stderr, exit_code FROM items WHERE id>? AND status='failed' AND failure_reason IS NULL ORDER BY id LIMIT 32")
            .bind(last_id).fetch_all(&mut **tx).await?;
        if batch.is_empty() {
            break;
        }
        for row in batch {
            last_id = row.try_get("id")?;
            let stderr: Option<&str> = row.try_get("stderr")?;
            let reason = failure_reason(stderr.unwrap_or_default(), row.try_get("exit_code")?);
            sqlx::query("UPDATE items SET failure_reason=? WHERE id=?")
                .bind(reason)
                .bind(last_id)
                .execute(&mut **tx)
                .await?;
        }
    }
    Ok(())
}

impl Store {
    pub(super) async fn error_run(
        &mut self,
        run: Option<i64>,
    ) -> Result<Option<(i64, String, String)>> {
        Ok(sqlx::query_as("SELECT id,logical_id,status FROM jobs WHERE ?1 IS NULL OR id=?1 ORDER BY (status='active') DESC,id DESC LIMIT 1")
            .bind(run).fetch_optional(&mut self.conn).await?)
    }

    pub async fn errors(&mut self, query: ErrorQuery) -> Result<ErrorReport> {
        match query {
            ErrorQuery::Item(item_id) => {
                let row = sqlx::query(
                    "SELECT job_id,status,path,worker_name,exit_code,stderr FROM items WHERE id=?",
                )
                .bind(item_id)
                .fetch_optional(&mut self.conn)
                .await?
                .ok_or(StoreError::UnknownItem(item_id))?;
                let status: String = row.try_get("status")?;
                if status != "failed" {
                    return Err(StoreError::ItemNotFailed(item_id, status));
                }
                Ok(ErrorReport::Item {
                    item_id,
                    run_id: row.try_get("job_id")?,
                    path: row.try_get::<String, _>("path")?.into(),
                    worker: row.try_get("worker_name")?,
                    exit_code: row.try_get("exit_code")?,
                    stderr: row
                        .try_get::<Option<String>, _>("stderr")?
                        .unwrap_or_default(),
                })
            }
            ErrorQuery::Run(run) => {
                let Some((run_id, job, status)) = self.error_run(run).await? else {
                    return match run {
                        None => Ok(ErrorReport::NoRuns),
                        Some(id) => Err(StoreError::UnknownRun(id)),
                    };
                };
                let done = sqlx::query_scalar(
                    "SELECT COUNT(*) FROM items WHERE job_id=? AND status='done'",
                )
                .bind(run_id)
                .fetch_one(&mut self.conn)
                .await?;
                let rows = sqlx::query("SELECT failure_reason,worker_name,COUNT(*) AS n,MIN(id) AS example FROM items
                    WHERE job_id=? AND status='failed' GROUP BY failure_reason,worker_name ORDER BY failure_reason,worker_name")
                    .bind(run_id).fetch_all(&mut self.conn).await?;
                let mut groups = BTreeMap::new();
                let mut failed = 0;
                for row in rows {
                    let reason: String = row.try_get("failure_reason")?;
                    let example = row.try_get("example")?;
                    let count: i64 = row.try_get("n")?;
                    let group = groups.entry(reason.clone()).or_insert_with(|| ErrorGroup {
                        reason,
                        count: 0,
                        example,
                        workers: Vec::new(),
                    });
                    group.example = group.example.min(example);
                    group.count += count;
                    group.workers.push(row.try_get("worker_name")?);
                    failed += count;
                }
                let mut groups: Vec<_> = groups.into_values().collect();
                groups.sort_by_key(|g| (std::cmp::Reverse(g.count), g.example));
                Ok(ErrorReport::Run(RunErrors {
                    run_id,
                    job,
                    completed: status == "completed",
                    done,
                    failed,
                    groups,
                }))
            }
        }
    }
}
