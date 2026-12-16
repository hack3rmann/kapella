mod errors;

use kapella_job_info::{WorkerDecision, WorkerState, WorkerStatus};
use serde::{Deserialize, Serialize};
use sqlx::sqlite::{SqliteConnectOptions, SqliteConnection, SqliteRow};
use sqlx::{Connection, Row};
use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    time::{SystemTime, UNIX_EPOCH},
};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum StoreError {
    #[error(
        "unfinished legacy job: finish the queue with the previous version of Kapella before upgrading"
    )]
    UnfinishedLegacyJob,
    #[error(transparent)]
    Sqlite(#[from] sqlx::Error),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error("failed to create store dir {}", path.display())]
    CreateDir {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("both {first} and {second} map to results/{key}")]
    ResultCollision {
        first: String,
        second: String,
        key: String,
    },
    #[error("active run {0} already uses this job id or results directory")]
    ActiveRunConflict(i64),
    #[error("unknown [env].id: {0}")]
    UnknownEnv(String),
    #[error("unknown worker: {0}")]
    UnknownWorker(String),
    #[error(transparent)]
    InvalidControl(#[from] std::io::Error),
    #[error("missing job {job_id} for item {item_id}")]
    MissingJob { job_id: i64, item_id: i64 },
    #[error("unknown job status: {0}")]
    UnknownJobStatus(String),
    #[error("complete_item status must be done or failed")]
    InvalidCompleteStatus,
    #[error("unknown run {0}")]
    UnknownRun(i64),
    #[error("unknown item {0}")]
    UnknownItem(i64),
    #[error("item {0} has status {1}")]
    ItemNotFailed(i64, String),
}

pub type Result<T> = std::result::Result<T, StoreError>;

const INSERT_ITEM_SQL: &str =
    "INSERT OR IGNORE INTO items (job_id, path, rel_path, status) VALUES (?1, ?2, ?3, ?4)";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JobStatus {
    Active,
    Completed,
}

impl JobStatus {
    fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Completed => "completed",
        }
    }

    fn parse(value: &str) -> Result<Self> {
        match value {
            "active" => Ok(Self::Active),
            "completed" => Ok(Self::Completed),
            other => Err(StoreError::UnknownJobStatus(other.to_string())),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ItemStatus {
    Pending,
    Leased,
    Done,
    Failed,
}

impl ItemStatus {
    fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Leased => "leased",
            Self::Done => "done",
            Self::Failed => "failed",
        }
    }
}

#[derive(Clone, Debug)]
pub struct NewJob {
    pub logical_id: String,
    pub command: String,
    pub env_id: String,
    pub env_setup: String,
    pub env_fingerprint: String,
    pub rerun_if: Option<String>,
    pub outputs: Vec<String>,
    pub toml_dir: PathBuf,
    pub results_root: PathBuf,
}

#[derive(Clone, Debug)]
pub struct JobRecord {
    pub env_generation: i64,
    pub run_token: Option<String>,
    pub id: i64,
    pub logical_id: String,
    pub command: String,
    pub env_id: String,
    pub env_setup: String,
    pub env_fingerprint: String,
    pub rerun_if: Option<String>,
    pub outputs: Vec<String>,
    pub toml_dir: PathBuf,
    pub results_root: PathBuf,
    pub relative_results: bool,
    pub status: JobStatus,
}

#[derive(Clone, Debug)]
pub struct ItemRecord {
    pub id: i64,
    pub job_id: i64,
    pub path: PathBuf,
    pub rel_path: String,
    pub status: ItemStatus,
    pub exit_code: Option<i32>,
    pub stderr: Option<String>,
    pub result_dir: Option<PathBuf>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct StatusCounts {
    pub runs: Vec<kapella_job_info::RunProgress>,
    pub workers: Vec<WorkerStatus>,
}

pub struct Store {
    last_seen: HashMap<String, std::time::Instant>,
    conn: SqliteConnection,
}

impl Store {
    pub async fn open(path: &Path) -> Result<Self> {
        if let Some(parent) = path.parent() {
            tokio::fs::create_dir_all(parent)
                .await
                .map_err(|source| StoreError::CreateDir {
                    path: parent.to_path_buf(),
                    source,
                })?;
        }

        let options = SqliteConnectOptions::new()
            .filename(path)
            .create_if_missing(true);

        let conn = SqliteConnection::connect_with(&options).await?;
        let mut store = Self {
            conn,
            last_seen: HashMap::new(),
        };
        store.migrate().await?;
        Ok(store)
    }

    async fn migrate(&mut self) -> Result<()> {
        let mut tx = self.conn.begin_with("BEGIN IMMEDIATE").await?;
        let columns: Vec<String> = sqlx::query_scalar("SELECT name FROM pragma_table_info('jobs')")
            .fetch_all(&mut *tx)
            .await?;
        let has = |name| columns.iter().any(|column| column == name);
        if has("env_vars_json") || has("env_setup_name") {
            let unfinished: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM jobs WHERE status='active')
                     OR EXISTS(SELECT 1 FROM items WHERE status IN ('leased','pending'))",
            )
            .fetch_one(&mut *tx)
            .await?;
            if unfinished {
                return Err(StoreError::UnfinishedLegacyJob);
            }
            if has("env_vars_json") {
                sqlx::query("ALTER TABLE jobs DROP COLUMN env_vars_json")
                    .execute(&mut *tx)
                    .await?;
            }
            if has("env_setup_name") {
                sqlx::query("ALTER TABLE jobs DROP COLUMN env_setup_name")
                    .execute(&mut *tx)
                    .await?;
            }
        }
        if !columns.is_empty() && !has("env_fingerprint") {
            sqlx::query("ALTER TABLE jobs ADD COLUMN env_fingerprint TEXT NOT NULL DEFAULT ''")
                .execute(&mut *tx)
                .await?;
        }
        sqlx::query(
            r#"
            CREATE TABLE IF NOT EXISTS jobs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                logical_id TEXT NOT NULL,
                command TEXT NOT NULL,
                env_id TEXT NOT NULL,
                env_setup TEXT NOT NULL,
                env_fingerprint TEXT NOT NULL DEFAULT '',
                outputs_json TEXT NOT NULL,
                toml_dir TEXT NOT NULL,
                results_root TEXT NOT NULL,
                status TEXT NOT NULL,
                created_at INTEGER NOT NULL
            );
            "#,
        )
        .execute(&mut *tx)
        .await?;
        sqlx::query(
            r#"
            CREATE TABLE IF NOT EXISTS items (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                job_id INTEGER NOT NULL REFERENCES jobs(id),
                path TEXT NOT NULL,
                rel_path TEXT NOT NULL,
                status TEXT NOT NULL,
                exit_code INTEGER,
                stderr TEXT,
                result_dir TEXT,
                leased_at INTEGER,
                finished_at INTEGER,
                UNIQUE(job_id, path)
            );
            "#,
        )
        .execute(&mut *tx)
        .await?;
        if !has("completion_order") {
            sqlx::query("ALTER TABLE jobs ADD COLUMN completion_order INTEGER")
                .execute(&mut *tx)
                .await?;
            sqlx::query("UPDATE jobs SET status='completed' WHERE status='active' AND NOT EXISTS (SELECT 1 FROM items WHERE items.job_id=jobs.id)")
                .execute(&mut *tx).await?;
            sqlx::query("UPDATE jobs SET completion_order=id WHERE status='completed'")
                .execute(&mut *tx)
                .await?;
        }
        sqlx::query(
            "CREATE UNIQUE INDEX IF NOT EXISTS jobs_completed_order ON jobs(completion_order)",
        )
        .execute(&mut *tx)
        .await?;
        sqlx::query("CREATE INDEX IF NOT EXISTS jobs_active_idx ON jobs(id) WHERE status='active'")
            .execute(&mut *tx)
            .await?;
        sqlx::query("CREATE TABLE IF NOT EXISTS scheduler (singleton INTEGER PRIMARY KEY CHECK(singleton=1), last_run INTEGER NOT NULL)").execute(&mut *tx).await?;
        sqlx::query("INSERT OR IGNORE INTO scheduler VALUES (1,0)")
            .execute(&mut *tx)
            .await?;
        sqlx::query("CREATE INDEX IF NOT EXISTS items_lease_queue ON items(job_id,id) WHERE status='pending'").execute(&mut *tx).await?;
        errors::migrate(&mut tx).await?;
        sqlx::query("CREATE INDEX IF NOT EXISTS items_status_idx ON items(status);")
            .execute(&mut *tx)
            .await?;
        sqlx::query("CREATE TABLE IF NOT EXISTS env_generations (env_id TEXT PRIMARY KEY, generation INTEGER NOT NULL)").execute(&mut *tx).await?;
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS job_env_policy (
            job_id INTEGER PRIMARY KEY REFERENCES jobs(id), generation INTEGER NOT NULL,
            rerun_if TEXT, run_token TEXT NOT NULL
        )",
        )
        .execute(&mut *tx)
        .await?;
        // A pre-policy unfinished run also needs a stable token for worker pins.
        sqlx::query(
            "INSERT OR IGNORE INTO job_env_policy(job_id,generation,run_token)
            SELECT id,0,lower(hex(randomblob(16))) FROM jobs WHERE status='active'
            AND NOT EXISTS (SELECT 1 FROM job_env_policy WHERE job_id=jobs.id)",
        )
        .execute(&mut *tx)
        .await?;
        let has_layout: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM pragma_table_info('jobs') WHERE name='result_layout')",
        )
        .fetch_one(&mut *tx)
        .await?;
        if !has_layout {
            sqlx::query("ALTER TABLE jobs ADD COLUMN result_layout INTEGER NOT NULL DEFAULT 1")
                .execute(&mut *tx)
                .await?;
        }
        sqlx::query("CREATE INDEX IF NOT EXISTS item_result_keys ON items(job_id, rel_path)")
            .execute(&mut *tx)
            .await?;
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS workers (
                name TEXT PRIMARY KEY, ip TEXT NOT NULL, session INTEGER UNIQUE,
                item_id INTEGER, started_at INTEGER
            )",
        )
        .execute(&mut *tx)
        .await?;
        sqlx::query("CREATE TABLE IF NOT EXISTS worker_control(name TEXT PRIMARY KEY, desired TEXT NOT NULL, applied TEXT)")
            .execute(&mut *tx).await?;
        tx.commit().await?;
        sqlx::query("PRAGMA journal_mode = WAL")
            .execute(&mut self.conn)
            .await?;
        Ok(())
    }

    pub async fn resume_leased(&mut self) -> Result<u64> {
        sqlx::query("UPDATE workers SET session=NULL, item_id=NULL, started_at=NULL")
            .execute(&mut self.conn)
            .await?;
        let result = sqlx::query(
            "UPDATE items SET status = ?1, leased_at = NULL, worker_name = NULL WHERE status = ?2",
        )
        .bind(ItemStatus::Pending.as_str())
        .bind(ItemStatus::Leased.as_str())
        .execute(&mut self.conn)
        .await?;
        Ok(result.rows_affected())
    }

    pub async fn request_env_rebuild(&mut self, env_id: &str) -> Result<()> {
        let changed = sqlx::query(
            "INSERT INTO env_generations(env_id, generation)
             SELECT ?, 1 WHERE EXISTS (SELECT 1 FROM jobs WHERE env_id=?)
             ON CONFLICT(env_id) DO UPDATE SET generation=generation+1",
        )
        .bind(env_id)
        .bind(env_id)
        .execute(&mut self.conn)
        .await?;
        if changed.rows_affected() == 0 {
            return Err(StoreError::UnknownEnv(env_id.to_owned()));
        }
        Ok(())
    }

    pub async fn create_job(
        &mut self,
        job: &NewJob,
        items: impl IntoIterator<Item = (PathBuf, String)>,
    ) -> Result<i64> {
        let mut tx = self.conn.begin_with("BEGIN IMMEDIATE").await?;
        if let Some(run) = sqlx::query_scalar(
            "SELECT id FROM jobs WHERE status='active' AND (logical_id=? OR results_root=?)",
        )
        .bind(&job.logical_id)
        .bind(job.results_root.to_string_lossy().as_ref())
        .fetch_optional(&mut *tx)
        .await?
        {
            return Err(StoreError::ActiveRunConflict(run));
        }
        let now = now_secs();
        let result = sqlx::query(
            r#"
            INSERT INTO jobs (
                logical_id, command, env_id, env_setup, env_fingerprint,
                outputs_json, toml_dir, results_root, status, created_at, result_layout
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, 2)
            "#,
        )
        .bind(&job.logical_id)
        .bind(&job.command)
        .bind(&job.env_id)
        .bind(&job.env_setup)
        .bind(&job.env_fingerprint)
        .bind(serde_json::to_string(&job.outputs)?)
        .bind(job.toml_dir.to_string_lossy().as_ref())
        .bind(job.results_root.to_string_lossy().as_ref())
        .bind(JobStatus::Active.as_str())
        .bind(now)
        .execute(&mut *tx)
        .await?;
        let id = result.last_insert_rowid();
        sqlx::query("INSERT INTO job_env_policy(job_id,generation,rerun_if,run_token)
            VALUES (?, COALESCE((SELECT generation FROM env_generations WHERE env_id=?),0), ?, lower(hex(randomblob(16))))")
            .bind(id).bind(&job.env_id).bind(&job.rerun_if).execute(&mut *tx).await?;
        if Self::write_items(&mut tx, id, items, true).await? == 0 {
            Self::finish_run(&mut tx, id).await?;
        }
        tx.commit().await?;
        Ok(id)
    }

    pub async fn active_job(&mut self) -> Result<Option<JobRecord>> {
        self.query_job(
            "SELECT id, logical_id, command, env_id, env_setup, env_fingerprint, outputs_json, toml_dir, results_root, status, result_layout, policy.rerun_if, policy.run_token, COALESCE(policy.generation,0) AS generation
             FROM jobs LEFT JOIN job_env_policy policy ON policy.job_id=jobs.id WHERE status = ?1 ORDER BY id DESC LIMIT 1",
            &[JobStatus::Active.as_str()],
        )
        .await
    }

    pub async fn active_job_by_logical_id(
        &mut self,
        logical_id: &str,
    ) -> Result<Option<JobRecord>> {
        let row = sqlx::query(
            "SELECT id, logical_id, command, env_id, env_setup, env_fingerprint, outputs_json, toml_dir, results_root, status, result_layout, policy.rerun_if, policy.run_token, COALESCE(policy.generation,0) AS generation
             FROM jobs LEFT JOIN job_env_policy policy ON policy.job_id=jobs.id WHERE status = ?1 AND logical_id = ?2 ORDER BY id DESC LIMIT 1",
        )
        .bind(JobStatus::Active.as_str())
        .bind(logical_id)
        .fetch_optional(&mut self.conn)
        .await?;

        row.map(|row| job_from_row(&row)).transpose()
    }

    async fn query_job(&mut self, sql: &str, binds: &[&str]) -> Result<Option<JobRecord>> {
        let mut query = sqlx::query(sql);
        for bind in binds {
            query = query.bind(*bind);
        }
        let row = query.fetch_optional(&mut self.conn).await?;
        row.map(|row| job_from_row(&row)).transpose()
    }

    pub async fn job(&mut self, job_id: i64) -> Result<Option<JobRecord>> {
        Self::read_job(&mut self.conn, job_id).await
    }

    async fn read_job(conn: &mut SqliteConnection, job_id: i64) -> Result<Option<JobRecord>> {
        let row = sqlx::query(
            "SELECT id, logical_id, command, env_id, env_setup, env_fingerprint, outputs_json, toml_dir, results_root, status, result_layout, policy.rerun_if, policy.run_token, COALESCE(policy.generation,0) AS generation
             FROM jobs LEFT JOIN job_env_policy policy ON policy.job_id=jobs.id WHERE id = ?1",
        )
        .bind(job_id)
        .fetch_optional(conn)
        .await?;

        row.map(|row| job_from_row(&row)).transpose()
    }

    pub async fn insert_items(
        &mut self,
        job_id: i64,
        items: impl IntoIterator<Item = (PathBuf, String)>,
    ) -> Result<u64> {
        let mut tx = self.conn.begin().await?;
        let relative: bool = sqlx::query_scalar("SELECT result_layout=2 FROM jobs WHERE id=?")
            .bind(job_id)
            .fetch_one(&mut *tx)
            .await?;
        let inserted = Self::write_items(&mut tx, job_id, items, relative).await?;
        tx.commit().await?;
        Ok(inserted)
    }

    async fn write_items(
        conn: &mut SqliteConnection,
        job_id: i64,
        items: impl IntoIterator<Item = (PathBuf, String)>,
        relative: bool,
    ) -> Result<u64> {
        let mut inserted = 0u64;
        for (path, rel_path) in items {
            if relative {
                let source = path.to_string_lossy();
                if sqlx::query_scalar::<_, bool>(
                    "SELECT EXISTS(SELECT 1 FROM items WHERE job_id=? AND path=?)",
                )
                .bind(job_id)
                .bind(source.as_ref())
                .fetch_one(&mut *conn)
                .await?
                {
                    continue;
                }
                if let Some(first) = sqlx::query_scalar(
                    "SELECT path FROM items WHERE job_id=? AND rel_path=? LIMIT 1",
                )
                .bind(job_id)
                .bind(&rel_path)
                .fetch_optional(&mut *conn)
                .await?
                {
                    return Err(StoreError::ResultCollision {
                        first,
                        second: source.into_owned(),
                        key: rel_path,
                    });
                }
            }
            let result = sqlx::query(INSERT_ITEM_SQL)
                .bind(job_id)
                .bind(path.to_string_lossy().as_ref())
                .bind(&rel_path)
                .bind(ItemStatus::Pending.as_str())
                .execute(&mut *conn)
                .await?;
            inserted += result.rows_affected();
        }
        Ok(inserted)
    }

    pub async fn lease_next(&mut self, worker: &str) -> Result<Option<(JobRecord, ItemRecord)>> {
        let mut tx = self.conn.begin_with("BEGIN IMMEDIATE").await?;
        let row = sqlx::query(
            "SELECT id, job_id, path, rel_path, status FROM items WHERE status='pending' AND job_id=(
                SELECT j.id FROM jobs j CROSS JOIN scheduler s WHERE j.status='active'
                AND EXISTS (SELECT 1 FROM items i WHERE i.job_id=j.id AND i.status='pending')
                ORDER BY (j.id <= s.last_run), j.id LIMIT 1) ORDER BY id LIMIT 1",
        ).fetch_optional(&mut *tx).await?;

        let Some(row) = row else {
            tx.commit().await?;
            return Ok(None);
        };

        let mut item = ItemRecord {
            id: row.try_get(0)?,
            job_id: row.try_get(1)?,
            path: PathBuf::from(row.try_get::<String, _>(2)?),
            rel_path: row.try_get(3)?,
            status: ItemStatus::Pending,
            exit_code: None,
            stderr: None,
            result_dir: None,
        };

        let now = now_secs();
        sqlx::query("UPDATE items SET status = ?1, leased_at = ?2, worker_name = ?5 WHERE id = ?3 AND status = ?4")
            .bind(ItemStatus::Leased.as_str())
            .bind(now)
            .bind(item.id)
            .bind(ItemStatus::Pending.as_str())
            .bind(worker)
            .execute(&mut *tx)
            .await?;
        sqlx::query("UPDATE scheduler SET last_run=? WHERE singleton=1")
            .bind(item.job_id)
            .execute(&mut *tx)
            .await?;
        let Some(job) = Self::read_job(&mut tx, item.job_id).await? else {
            return Err(StoreError::MissingJob {
                job_id: item.job_id,
                item_id: item.id,
            });
        };

        tx.commit().await?;
        item.status = ItemStatus::Leased;
        Ok(Some((job, item)))
    }

    pub async fn requeue_item(&mut self, item_id: i64) -> Result<()> {
        sqlx::query("UPDATE items SET status = ?1, leased_at = NULL, worker_name = NULL WHERE id = ?2 AND status = ?3")
            .bind(ItemStatus::Pending.as_str())
            .bind(item_id)
            .bind(ItemStatus::Leased.as_str())
            .execute(&mut self.conn)
            .await?;
        Ok(())
    }

    pub async fn complete_item(
        &mut self,
        item_id: i64,
        status: ItemStatus,
        exit_code: i32,
        stderr: &str,
        result_dir: Option<&Path>,
    ) -> Result<()> {
        if !matches!(status, ItemStatus::Done | ItemStatus::Failed) {
            return Err(StoreError::InvalidCompleteStatus);
        }

        let mut tx = self.conn.begin().await?;
        let now = now_secs();
        sqlx::query(
            r#"
            UPDATE items
            SET status = ?1, exit_code = ?2, stderr = ?3, result_dir = ?4, finished_at = ?5, failure_reason = ?7,
                failure_seq = CASE WHEN ?1='failed' THEN COALESCE(failure_seq,(SELECT COALESCE(MAX(failure_seq),0)+1 FROM items)) END
            WHERE id = ?6
            "#,
        )
        .bind(status.as_str())
        .bind(exit_code)
        .bind(stderr)
        .bind(result_dir.map(|path| path.to_string_lossy().into_owned()))
        .bind(now)
        .bind(item_id)
        .bind((status == ItemStatus::Failed).then(|| errors::failure_reason(stderr, Some(exit_code))))
        .execute(&mut *tx)
        .await?;

        let job_id: Option<i64> = sqlx::query("SELECT job_id FROM items WHERE id = ?1")
            .bind(item_id)
            .fetch_optional(&mut *tx)
            .await?
            .map(|row| row.try_get(0))
            .transpose()?;

        if let Some(job_id) = job_id {
            let remaining: i64 = sqlx::query(
                "SELECT COUNT(*) as count FROM items WHERE job_id = ?1 AND status IN (?2, ?3)",
            )
            .bind(job_id)
            .bind(ItemStatus::Pending.as_str())
            .bind(ItemStatus::Leased.as_str())
            .fetch_one(&mut *tx)
            .await?
            .try_get("count")?;

            if remaining == 0 {
                Self::finish_run(&mut tx, job_id).await?;
            }
        }

        tx.commit().await?;
        Ok(())
    }

    async fn finish_run(conn: &mut SqliteConnection, id: i64) -> Result<()> {
        sqlx::query("UPDATE jobs SET status='completed', completion_order=(SELECT COALESCE(MAX(completion_order),0)+1 FROM jobs) WHERE id=? AND status='active'")
            .bind(id).execute(conn).await?;
        Ok(())
    }

    pub async fn active_run_tokens(&mut self) -> Result<(i64, Vec<String>)> {
        // A start or completion advances this revision. A late delivery from an
        // earlier worker session must not discard newer environment pins.
        let snapshot = sqlx::query_scalar(
            "SELECT COALESCE(MAX(id),0)+(SELECT COALESCE(MAX(completion_order),0) FROM jobs) FROM jobs"
        ).fetch_one(&mut self.conn).await?;
        let tokens = sqlx::query_scalar(
            "SELECT run_token FROM job_env_policy JOIN jobs ON jobs.id=job_id WHERE status='active'"
        ).fetch_all(&mut self.conn).await?;
        Ok((snapshot, tokens))
    }

    pub async fn control(
        &mut self,
        name: &str,
        duration: Option<std::time::Duration>,
    ) -> Result<WorkerDecision> {
        let next = WorkerDecision::new(duration, true)?;
        let result=sqlx::query("INSERT INTO worker_control(name,desired) SELECT name,? FROM workers WHERE name=? ON CONFLICT(name) DO UPDATE SET desired=excluded.desired")
            .bind(serde_json::to_string(&next)?).bind(name).execute(&mut self.conn).await?;
        if result.rows_affected() == 0 {
            return Err(StoreError::UnknownWorker(name.into()));
        }
        Ok(next)
    }

    pub async fn sync_worker(
        &mut self,
        name: &str,
        ip: &str,
        applied: WorkerDecision,
    ) -> Result<WorkerDecision> {
        sqlx::query("INSERT OR IGNORE INTO workers(name,ip) VALUES(?,?)")
            .bind(name)
            .bind(ip)
            .execute(&mut self.conn)
            .await?;
        let stored: Option<String> =
            sqlx::query_scalar("SELECT desired FROM worker_control WHERE name=?")
                .bind(name)
                .fetch_optional(&mut self.conn)
                .await?;
        let desired: WorkerDecision = stored
            .as_deref()
            .map(serde_json::from_str)
            .transpose()?
            .unwrap_or_default();
        let latest = if applied.newer(desired) {
            applied
        } else {
            desired
        };
        sqlx::query(
            "INSERT INTO worker_control(name,desired,applied) VALUES(?,?,?)
                ON CONFLICT(name) DO UPDATE SET desired=excluded.desired,applied=excluded.applied
                WHERE desired!=excluded.desired OR applied IS NOT excluded.applied",
        )
        .bind(name)
        .bind(serde_json::to_string(&latest)?)
        .bind(serde_json::to_string(&applied)?)
        .execute(&mut self.conn)
        .await?;
        self.last_seen
            .insert(name.to_owned(), std::time::Instant::now());
        Ok(latest)
    }

    pub async fn available(&mut self, session: i64) -> Result<bool> {
        let row=sqlx::query("SELECT c.desired FROM workers w LEFT JOIN worker_control c USING(name) WHERE session=? AND item_id IS NULL")
            .bind(session).fetch_optional(&mut self.conn).await?;
        let Some(row) = row else { return Ok(false) };
        let desired: Option<String> = row.try_get(0)?;
        Ok(!desired
            .map(|s| serde_json::from_str::<WorkerDecision>(&s))
            .transpose()?
            .unwrap_or_default()
            .suspended())
    }

    pub async fn worker_connected(&mut self, session: i64, name: &str, ip: &str) -> Result<()> {
        sqlx::query(
            "INSERT INTO workers(name, ip, session) VALUES(?, ?, ?)
             ON CONFLICT(name) DO UPDATE SET ip=excluded.ip, session=excluded.session,
                 item_id=NULL, started_at=NULL
             WHERE workers.session IS NULL OR workers.session < excluded.session",
        )
        .bind(name)
        .bind(ip)
        .bind(session)
        .execute(&mut self.conn)
        .await?;
        Ok(())
    }

    pub async fn worker_assignment(&mut self, session: i64, item_id: Option<i64>) -> Result<()> {
        sqlx::query("UPDATE workers SET item_id=?,started_at=? WHERE session=?")
            .bind(item_id)
            .bind(item_id.map(|_| now_secs()))
            .bind(session)
            .execute(&mut self.conn)
            .await?;
        Ok(())
    }

    pub async fn worker_disconnected(&mut self, session: i64) -> Result<()> {
        sqlx::query("UPDATE workers SET session=NULL,item_id=NULL,started_at=NULL WHERE session=?")
            .bind(session)
            .execute(&mut self.conn)
            .await?;
        Ok(())
    }

    pub async fn status(&mut self) -> Result<StatusCounts> {
        let mut counts = StatusCounts::default();
        let rows = sqlx::query(
            "SELECT j.id,j.logical_id,j.status,
            COUNT(i.id) FILTER (WHERE i.status='pending') AS pending,
            COUNT(i.id) FILTER (WHERE i.status='leased') AS leased,
            COUNT(i.id) FILTER (WHERE i.status='done') AS done,
            COUNT(i.id) FILTER (WHERE i.status='failed') AS failed
            FROM jobs j LEFT JOIN items i ON i.job_id=j.id
            WHERE j.status='active' OR (NOT EXISTS(SELECT 1 FROM jobs WHERE status='active')
            AND j.completion_order=(SELECT MAX(completion_order) FROM jobs))
            GROUP BY j.id ORDER BY j.id",
        )
        .fetch_all(&mut self.conn)
        .await?;
        for row in rows {
            counts.runs.push(kapella_job_info::RunProgress {
                run_id: row.try_get("id")?,
                job_id: row.try_get("logical_id")?,
                state: row.try_get("status")?,
                pending: row.try_get::<i64, _>("pending")? as u64,
                leased: row.try_get::<i64, _>("leased")? as u64,
                done: row.try_get::<i64, _>("done")? as u64,
                failed: row.try_get::<i64, _>("failed")? as u64,
            });
        }
        let rows = sqlx::query(
            "SELECT w.name, w.ip, w.session, w.item_id, w.started_at, i.path, i.job_id AS run_id, j.logical_id, c.desired,c.applied
             FROM workers w LEFT JOIN items i ON i.id=w.item_id
             LEFT JOIN jobs j ON j.id=i.job_id LEFT JOIN worker_control c ON c.name=w.name ORDER BY w.name",
        )
        .fetch_all(&mut self.conn)
        .await?;
        for row in rows {
            let state = match (
                row.try_get::<Option<i64>, _>("session")?,
                row.try_get::<Option<i64>, _>("item_id")?,
            ) {
                (None, _) => WorkerState::Offline,
                (Some(_), None) => WorkerState::Idle,
                (Some(_), Some(item_id)) => WorkerState::Busy {
                    run_id: row.try_get("run_id")?,
                    job_id: row.try_get("logical_id")?,
                    item_id,
                    path: PathBuf::from(row.try_get::<String, _>("path")?),
                    elapsed_secs: now_secs().saturating_sub(row.try_get("started_at")?).max(0)
                        as u64,
                },
            };
            let parse = |col: &str| -> Result<Option<WorkerDecision>> {
                Ok(row
                    .try_get::<Option<String>, _>(col)?
                    .map(|s| serde_json::from_str(&s))
                    .transpose()?)
            };
            let desired = parse("desired")?;
            let applied = parse("applied")?;
            let name: String = row.try_get("name")?;
            let recent = self
                .last_seen
                .get(&name)
                .is_some_and(|seen| seen.elapsed() < std::time::Duration::from_secs(5));
            let state = match applied
                .filter(|d| d.suspended() && recent)
                .and_then(|d| d.until_ns)
            {
                Some(ns) => WorkerState::Suspended {
                    suspended_until: humantime::format_rfc3339_nanos(
                        UNIX_EPOCH + std::time::Duration::from_nanos(ns as u64),
                    )
                    .to_string(),
                },
                None => state,
            };
            counts.workers.push(WorkerStatus {
                last_applied: applied.filter(|d| d.issued_ns != 0),
                pending_command: desired.filter(|_| desired != applied),
                name,
                ip: row.try_get("ip")?,
                state,
            });
        }
        Ok(counts)
    }
}

fn job_from_row(row: &SqliteRow) -> Result<JobRecord> {
    let outputs_json: String = row.try_get("outputs_json")?;
    let status: String = row.try_get("status")?;
    Ok(JobRecord {
        id: row.try_get("id")?,
        logical_id: row.try_get("logical_id")?,
        command: row.try_get("command")?,
        env_generation: row.try_get("generation")?,
        rerun_if: row.try_get("rerun_if")?,
        run_token: row.try_get("run_token")?,
        env_id: row.try_get("env_id")?,
        env_setup: row.try_get("env_setup")?,
        env_fingerprint: row.try_get("env_fingerprint")?,
        outputs: serde_json::from_str(&outputs_json)?,
        toml_dir: PathBuf::from(row.try_get::<String, _>("toml_dir")?),
        results_root: PathBuf::from(row.try_get::<String, _>("results_root")?),
        relative_results: row.try_get::<i64, _>("result_layout")? == 2,
        status: JobStatus::parse(&status)?,
    })
}

fn now_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_secs() as i64)
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;
    async fn database() -> Result<Store> {
        let conn = SqliteConnection::connect("sqlite::memory:").await?;
        let mut store = Store {
            conn,
            last_seen: HashMap::new(),
        };
        store.migrate().await?;
        Ok(store)
    }

    fn job() -> NewJob {
        NewJob {
            logical_id: "example".into(),
            command: "true".into(),
            env_id: "test".into(),
            env_setup: ":".into(),
            env_fingerprint: "test".into(),
            rerun_if: None,
            outputs: vec![],
            toml_dir: "/job".into(),
            results_root: "/job/results".into(),
        }
    }

    fn item(p: &str) -> (PathBuf, String) {
        (
            PathBuf::from(p),
            Path::new(p)
                .file_stem()
                .unwrap()
                .to_string_lossy()
                .into_owned(),
        )
    }

    #[tokio::test]
    async fn historical_errors_and_reassigned_items() -> Result<()> {
        use kapella_job_info::{ErrorQuery, ErrorReport};
        let mut store = database().await?;
        assert_eq!(
            store.errors(ErrorQuery::Run(None)).await?,
            ErrorReport::NoRuns
        );
        let run = store
            .create_job(&job(), [item("a.off"), item("b.off")])
            .await?;
        let (_, first) = store.lease_next("old").await?.unwrap();
        let log = "env setup failed: Клонирование в «repo»...\nHost key verification failed.\r\n";
        store
            .complete_item(first.id, ItemStatus::Failed, 128, log, None)
            .await?;
        sqlx::query("DROP INDEX items_run_errors")
            .execute(&mut store.conn)
            .await?;
        for statement in [
            "ALTER TABLE items DROP COLUMN worker_name",
            "ALTER TABLE items DROP COLUMN failure_reason",
        ] {
            sqlx::query(statement).execute(&mut store.conn).await?;
        }
        store.migrate().await?;
        let (_, second) = store.lease_next("original").await?.unwrap();
        store.requeue_item(second.id).await?;
        store.lease_next("replacement").await?;
        store
            .complete_item(second.id, ItemStatus::Failed, 128, log, None)
            .await?;
        store.migrate().await?;
        assert_eq!(store.status().await?.runs[0].run_id, run);
        let next = store.create_job(&job(), [item("c.off")]).await?;
        assert_eq!(store.status().await?.runs[0].run_id, next);
        let ErrorReport::Run(report) = store.errors(ErrorQuery::Run(Some(run))).await? else {
            panic!()
        };
        assert!(report.completed);
        assert_eq!((report.done, report.failed), (0, 2));
        let group = &report.groups[0];
        assert_eq!((group.count, group.example), (2, first.id));
        assert_eq!(group.reason, "git clone: Host key verification failed");
        assert_eq!(group.workers, [None, Some("replacement".to_owned())]);
        let ErrorReport::Item {
            stderr,
            worker,
            exit_code,
            ..
        } = store.errors(ErrorQuery::Item(first.id)).await?
        else {
            panic!()
        };
        assert_eq!(stderr, log);
        assert_eq!(worker, None);
        assert_eq!(exit_code, Some(128));
        let ErrorReport::Run(active) = store.errors(ErrorQuery::Run(None)).await? else {
            panic!()
        };
        assert_eq!(active.run_id, next);
        assert!(active.groups.is_empty());
        assert!(!active.completed);
        Ok(())
    }

    #[tokio::test]
    async fn migrate_generated_reasons_preserves_command_output() -> Result<()> {
        let mut store = database().await?;
        let run = store.create_job(&job(), []).await?;
        let cases = [
            (
                Some(0),
                "",
                "Отсутствуют объявленные результаты",
                "Missing declared outputs",
            ),
            (
                Some(42),
                " \n",
                "Код завершения 42, stderr пуст",
                "Exit code 42, empty stderr",
            ),
            (None, "", "Причина неизвестна", "Unknown cause"),
            (
                Some(1),
                "Причина неизвестна",
                "Причина неизвестна",
                "Причина неизвестна",
            ),
        ];
        for (i, (code, stderr, old, _)) in cases.iter().enumerate() {
            sqlx::query(
                "INSERT INTO items(job_id,path,rel_path,status,exit_code,stderr,failure_reason)
                VALUES (?1,?2,?2,'failed',?3,?4,?5)",
            )
            .bind(run)
            .bind(format!("{i}.txt"))
            .bind(code)
            .bind(stderr)
            .bind(old)
            .execute(&mut store.conn)
            .await?;
        }
        store.migrate().await?;
        let rows: Vec<(String, String)> =
            sqlx::query_as("SELECT stderr,failure_reason FROM items ORDER BY id")
                .fetch_all(&mut store.conn)
                .await?;
        for ((stderr, reason), (_, original, _, expected)) in rows.into_iter().zip(cases) {
            assert_eq!(stderr, original);
            assert_eq!(reason, expected);
        }
        Ok(())
    }

    #[tokio::test]
    async fn live_feed_cursors_scope_and_member_pages() -> Result<()> {
        use kapella_job_info::{ERROR_PAGE_SIZE, ErrorQuery::*, ErrorReport::*};
        let mut store = database().await?;
        let FeedOpened(empty) = store.errors(OpenFeed(None)).await? else {
            panic!()
        };
        assert!(empty.initial_runs.is_empty());
        let first = store.create_job(&job(), [item("first")]).await?;
        let (_, one) = store.lease_next("a").await?.unwrap();
        store
            .complete_item(one.id, ItemStatus::Failed, 1, "A", None)
            .await?;
        let FeedOpened(scope) = store.errors(OpenFeed(None)).await? else {
            panic!()
        };
        assert_eq!(scope.initial_runs, [first]);
        let FeedOpened(pinned) = store.errors(OpenFeed(Some(first))).await? else {
            panic!()
        };
        let n = ERROR_PAGE_SIZE + 1;
        let next = store
            .create_job(&job(), (0..n).map(|i| item(&format!("file{i}"))))
            .await?;
        // Completion order is independent of item IDs.
        let mut ids = Vec::new();
        for _ in 0..n {
            ids.push(store.lease_next("b").await?.unwrap().1.id);
        }
        for &id in ids.iter().rev() {
            store
                .complete_item(id, ItemStatus::Failed, 42, "A", None)
                .await?;
        }
        let Events(batch) = store
            .errors(FeedPage {
                scope: scope.clone(),
                after: 0,
            })
            .await?
        else {
            panic!()
        };
        assert_eq!(batch.len(), ERROR_PAGE_SIZE);
        assert!(
            batch
                .windows(2)
                .all(|pair| pair[0].sequence < pair[1].sequence)
        );
        let Events(tail) = store
            .errors(FeedPage {
                scope,
                after: batch.last().unwrap().sequence,
            })
            .await?
        else {
            panic!()
        };
        assert_eq!(tail.len(), 2);
        let Events(filtered) = store
            .errors(FeedPage {
                scope: pinned,
                after: 0,
            })
            .await?
        else {
            panic!()
        };
        assert_eq!(filtered.len(), 1);
        let Members(page) = store
            .errors(GroupPage {
                run: next,
                reason: "A".into(),
                after: 0,
            })
            .await?
        else {
            panic!()
        };
        assert_eq!(page[0].id, *ids.last().unwrap());
        let Members(last) = store
            .errors(GroupPage {
                run: next,
                reason: "A".into(),
                after: page.last().unwrap().sequence,
            })
            .await?
        else {
            panic!()
        };
        assert_eq!(last[0].id, ids[0]);
        sqlx::query("UPDATE items SET failure_seq=NULL,finished_at=1")
            .execute(&mut store.conn)
            .await?;
        store.migrate().await?;
        let Events(historical) = store
            .errors(FeedPage {
                scope: empty,
                after: 0,
            })
            .await?
        else {
            panic!()
        };
        assert_eq!(historical[0].run, first);
        let Members(reordered) = store
            .errors(GroupPage {
                run: next,
                reason: "A".into(),
                after: 0,
            })
            .await?
        else {
            panic!()
        };
        assert_eq!(reordered[0].id, ids[0]);
        Ok(())
    }

    #[test]
    fn compiler_and_output_errors() {
        assert_eq!(
            errors::failure_reason(
                "Cloning into 'repo'...\nfile.cpp:43: internal compiler error: Segmentation fault",
                Some(2)
            ),
            "GCC: internal compiler error: Segmentation fault"
        );
        assert_eq!(
            errors::failure_reason(
                "warning\nfailed to unpack outputs in /foo/bar: Permission denied",
                Some(0)
            ),
            "failed to unpack outputs: Permission denied"
        );
    }

    #[tokio::test]
    async fn migration_requires_drained_legacy_jobs_and_preserves_history() -> Result<()> {
        let mut store = database().await?;
        let old = store.create_job(&job(), [item("old.off")]).await?;
        sqlx::query("ALTER TABLE jobs ADD COLUMN env_vars_json TEXT DEFAULT '{}'")
            .execute(&mut store.conn)
            .await?;
        sqlx::query("ALTER TABLE jobs ADD COLUMN env_setup_name TEXT DEFAULT 'setup.bash'")
            .execute(&mut store.conn)
            .await?;
        assert!(matches!(
            store.migrate().await,
            Err(StoreError::UnfinishedLegacyJob)
        ));
        let (_, legacy_item) = store.lease_next("worker").await?.unwrap();
        assert!(matches!(
            store.migrate().await,
            Err(StoreError::UnfinishedLegacyJob)
        ));
        let fields: (String, String) =
            sqlx::query_as("SELECT env_setup_name, env_vars_json FROM jobs WHERE id=?")
                .bind(old)
                .fetch_one(&mut store.conn)
                .await?;
        assert_eq!(fields, ("setup.bash".into(), "{}".into()));
        store
            .complete_item(legacy_item.id, ItemStatus::Done, 0, "", None)
            .await?;
        store.migrate().await?;
        let obsolete: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM pragma_table_info('jobs') WHERE name IN ('env_vars_json', 'env_setup_name')")
            .fetch_one(&mut store.conn).await?;
        assert_eq!(obsolete, 0);
        assert_eq!(store.status().await?.runs[0].done, 1);

        let mut new_job = job();
        new_job.env_setup = "mkdir -p bin\nprintf ok > bin/ready".into();
        store.create_job(&new_job, [item("new.off")]).await?;
        let (_, leased) = store.lease_next("worker").await?.unwrap();
        store.migrate().await?;
        assert_eq!(store.resume_leased().await?, 1);
        let (resumed_job, resumed_item) = store.lease_next("worker").await?.unwrap();
        assert_eq!(resumed_item.id, leased.id);
        assert_eq!(resumed_job.env_setup, new_job.env_setup);
        Ok(())
    }

    #[tokio::test]
    async fn pause_reconciles_offline_changes_and_gates_leases() -> Result<()> {
        let mut store = database().await?;
        let ip = std::net::Ipv4Addr::LOCALHOST.to_string();
        store.worker_connected(1, "one", &ip).await?;
        let pause = store
            .control("one", Some(std::time::Duration::from_secs(60)))
            .await?;
        assert!(!store.available(1).await?);
        assert_eq!(
            store.status().await?.workers[0].pending_command,
            Some(pause)
        );
        let initial = WorkerDecision::default();
        assert_eq!(store.sync_worker("one", &ip, initial).await?, pause);
        store.sync_worker("one", &ip, pause).await?;
        assert!(matches!(
            store.status().await?.workers[0].state,
            WorkerState::Suspended { .. }
        ));
        let resume = WorkerDecision {
            issued_ns: pause.issued_ns + 1,
            coordinator: false,
            until_ns: None,
        };
        assert_eq!(store.sync_worker("one", &ip, resume).await?, resume);
        assert!(store.available(1).await?);
        assert_eq!(store.sync_worker("one", &ip, pause).await?, resume);
        Ok(())
    }

    #[tokio::test]
    async fn rebuild_is_snapshotted_at_job_creation() -> Result<()> {
        let mut store = database().await?;
        assert!(matches!(
            store.request_env_rebuild("test").await,
            Err(StoreError::UnknownEnv(_))
        ));
        let mut manifest = job();
        manifest.rerun_if = Some("test -f update".into());
        let first = store.create_job(&manifest, []).await?;
        store.request_env_rebuild("test").await?;
        store.request_env_rebuild("test").await?;
        let second = store.create_job(&manifest, []).await?;
        let first_run = store.job(first).await?.unwrap();
        let second_run = store.job(second).await?.unwrap();
        assert_eq!(first_run.env_generation, 0);
        assert_eq!(second_run.env_generation, 2);
        assert_eq!(second_run.rerun_if, manifest.rerun_if);
        assert!(first_run.run_token.is_some());
        assert_ne!(first_run.run_token, second_run.run_token);

        // Jobs created before the migration have no policy snapshot.
        sqlx::query("DELETE FROM job_env_policy WHERE job_id=?")
            .bind(first)
            .execute(&mut store.conn)
            .await?;
        let legacy = store.job(first).await?.unwrap();
        assert_eq!(legacy.env_generation, 0);
        assert!(legacy.run_token.is_none());
        assert!(legacy.rerun_if.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn round_robin_resume_and_last_completion() -> Result<()> {
        let temp = tempfile::tempdir().unwrap();
        let db = temp.path().join("store");
        let mut store = Store::open(&db).await?;
        assert!(store.status().await?.runs.is_empty());
        let history = store.create_job(&job(), [item("old")]).await?;
        let old = store.lease_next("w").await?.unwrap().1;
        store
            .complete_item(old.id, ItemStatus::Failed, 1, "old", None)
            .await?;
        let a = store.create_job(&job(), [item("a1"), item("a2")]).await?;
        assert_ne!(a, history);
        let a1 = store.lease_next("w").await?.unwrap().1;
        let mut second = job();
        second.logical_id = "other".into();
        assert!(
            matches!(store.create_job(&second,[item("bad")]).await,Err(StoreError::ActiveRunConflict(id)) if id==a)
        );
        second.results_root = "/other/results".into();
        let b = store.create_job(&second, [item("b1")]).await?;
        assert!(
            matches!(store.create_job(&job(),[item("bad")]).await,Err(StoreError::ActiveRunConflict(id)) if id==a)
        );
        let target = store.active_job_by_logical_id("other").await?.unwrap();
        assert_eq!(target.id, b);
        store.insert_items(target.id, [item("b2")]).await?;
        let runs = store.status().await?.runs;
        assert_eq!(
            runs.iter()
                .map(|r| (r.run_id, r.pending, r.leased, r.failed))
                .collect::<Vec<_>>(),
            [(a, 1, 1, 0), (b, 2, 0, 0)]
        );
        drop(store);
        let mut store = Store::open(&db).await?;
        assert_eq!(store.resume_leased().await?, 1);
        let b1 = store.lease_next("w1").await?.unwrap().1;
        assert_eq!(b1.job_id, b);
        let again = store.lease_next("w2").await?.unwrap().1;
        assert_eq!(again.id, a1.id);
        store.requeue_item(again.id).await?;
        let b2 = store.lease_next("w1").await?.unwrap().1;
        assert_eq!(b2.job_id, b);
        for id in [b1.id, b2.id] {
            store
                .complete_item(id, ItemStatus::Done, 0, "", None)
                .await?;
        }
        assert_eq!(store.status().await?.runs.len(), 1);
        for _ in 0..2 {
            let item = store.lease_next("w2").await?.unwrap().1;
            store
                .complete_item(item.id, ItemStatus::Done, 0, "", None)
                .await?;
        }
        let runs = store.status().await?.runs;
        assert_eq!(runs.len(), 1);
        assert_eq!(
            (runs[0].run_id, runs[0].done, runs[0].state.as_str()),
            (a, 2, "completed")
        );
        assert_eq!(store.error_run(None).await?.unwrap().0, a);
        let kapella_job_info::ErrorReport::FeedOpened(scope) = store
            .errors(kapella_job_info::ErrorQuery::OpenFeed(None))
            .await?
        else {
            panic!()
        };
        assert_eq!(scope.initial_runs, [a]);
        Ok(())
    }

    #[tokio::test]
    async fn result_conflicts_roll_back_start_and_add() -> Result<()> {
        let mut store = database().await?;
        assert!(matches!(
            store
                .create_job(&job(), [item("x.off"), item("x.stl")])
                .await,
            Err(StoreError::ResultCollision { .. })
        ));
        assert!(store.active_job().await?.is_none());
        let id = store.create_job(&job(), [item("x.off")]).await?;
        assert!(matches!(
            store.insert_items(id, [item("y.off"), item("x.stl")]).await,
            Err(StoreError::ResultCollision { .. })
        ));
        assert_eq!(store.status().await?.runs[0].pending, 1);
        assert_eq!(store.insert_items(id, [item("x.off")]).await?, 0);
        Ok(())
    }

    #[tokio::test]
    async fn late_disconnect_and_restart_preserve_known_worker() -> Result<()> {
        let mut store = database().await?;
        let previous_ip = std::net::Ipv4Addr::LOCALHOST.to_string();
        let current_ip = std::net::Ipv6Addr::LOCALHOST.to_string();
        store.worker_connected(1, "node", &previous_ip).await?;
        store.worker_connected(2, "node", &current_ip).await?;
        store.worker_disconnected(1).await?;
        assert_eq!(store.status().await?.workers[0].state, WorkerState::Idle);
        store.resume_leased().await?;
        let workers = store.status().await?.workers;
        assert_eq!(workers.len(), 1);
        assert_eq!(workers[0].ip, current_ip);
        assert_eq!(workers[0].state, WorkerState::Offline);
        Ok(())
    }
}
