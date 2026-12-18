use super::{Store, enum_to_str, parse_dt, str_to_enum};
use crate::model::{CreateTaskRequest, ListTasksQuery, TaskRecord, TaskStatus, UpdateTaskRequest};
use anyhow::Result;
use chrono::Utc;
use rusqlite::{OptionalExtension, params};
use uuid::Uuid;

impl Store {
    pub fn create_task(&self, req: CreateTaskRequest) -> Result<TaskRecord> {
        let now = Utc::now();
        let rec = TaskRecord {
            id: format!("tsk_{}", &Uuid::new_v4().simple().to_string()[..10]),
            repo_id: req.repo_id,
            title: req.title,
            description: req.description,
            status: TaskStatus::Open,
            created_by: req.created_by,
            assignee: req.assignee,
            role: req.role,
            depends_on: req.depends_on,
            tags: req.tags,
            note: None,
            created_at: now,
            updated_at: now,
        };
        let conn = self.conn.lock().expect("store lock poisoned");
        conn.execute(
            r#"
            INSERT INTO tasks (
                id, repo_id, title, description, status, created_by, assignee, role,
                depends_on, tags, note, created_at, updated_at
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)
            "#,
            params![
                &rec.id,
                &rec.repo_id,
                &rec.title,
                &rec.description,
                enum_to_str(&rec.status),
                &rec.created_by,
                &rec.assignee,
                &rec.role,
                serde_json::to_string(&rec.depends_on)?,
                serde_json::to_string(&rec.tags)?,
                &rec.note,
                rec.created_at.to_rfc3339(),
                rec.updated_at.to_rfc3339(),
            ],
        )?;
        Ok(rec)
    }

    pub fn update_task(&self, task_id: &str, req: UpdateTaskRequest) -> Result<TaskRecord> {
        let now = Utc::now();
        let conn = self.conn.lock().expect("store lock poisoned");
        let mut task: TaskRecord = conn
            .query_row(
                "SELECT id, repo_id, title, description, status, created_by, assignee, role, depends_on, tags, note, created_at, updated_at FROM tasks WHERE id = ?1",
                params![task_id],
                row_to_task,
            )
            .optional()?
            .ok_or_else(|| anyhow::anyhow!("task '{}' not found", task_id))?;

        if let Some(title) = req.title {
            task.title = title;
        }
        if let Some(description) = req.description {
            task.description = description;
        }
        if let Some(status) = req.status {
            task.status = status;
        }
        if let Some(assignee) = req.assignee {
            task.assignee = assignee;
        }
        if let Some(role) = req.role {
            task.role = role;
        }
        if let Some(note) = req.note {
            task.note = Some(note);
        }
        task.updated_at = now;

        conn.execute(
            "UPDATE tasks SET title = ?2, description = ?3, status = ?4, assignee = ?5, role = ?6, note = ?7, updated_at = ?8 WHERE id = ?1",
            params![
                &task.id,
                &task.title,
                &task.description,
                enum_to_str(&task.status),
                &task.assignee,
                &task.role,
                &task.note,
                task.updated_at.to_rfc3339(),
            ],
        )?;
        Ok(task)
    }

    pub fn list_tasks(&self, q: &ListTasksQuery) -> Result<Vec<TaskRecord>> {
        let conn = self.conn.lock().expect("store lock poisoned");
        if let Some(ref tid) = q.task_id {
            let task = conn
                .query_row(
                    "SELECT id, repo_id, title, description, status, created_by, assignee, role, depends_on, tags, note, created_at, updated_at FROM tasks WHERE id = ?1",
                    params![tid],
                    row_to_task,
                )
                .optional()?;
            return Ok(task.into_iter().collect());
        }
        let mut stmt = conn.prepare(
            "SELECT id, repo_id, title, description, status, created_by, assignee, role, depends_on, tags, note, created_at, updated_at FROM tasks WHERE repo_id = ?1 ORDER BY created_at ASC",
        )?;
        let rows = stmt.query_map(params![&q.repo_id], row_to_task)?;
        let mut out = Vec::new();
        for r in rows {
            let t = r?;
            if let Some(ref st) = q.status
                && &t.status != st
            {
                continue;
            }
            if let Some(ref a) = q.assignee
                && t.assignee.as_deref() != Some(a.as_str())
            {
                continue;
            }
            if let Some(ref role) = q.role
                && t.role.as_deref() != Some(role.as_str())
            {
                continue;
            }
            out.push(t);
        }
        Ok(out)
    }
}

fn row_to_task(r: &rusqlite::Row<'_>) -> rusqlite::Result<TaskRecord> {
    Ok(TaskRecord {
        id: r.get(0)?,
        repo_id: r.get(1)?,
        title: r.get(2)?,
        description: r.get(3)?,
        status: str_to_enum(&r.get::<_, String>(4)?),
        created_by: r.get(5)?,
        assignee: r.get(6)?,
        role: r.get(7)?,
        depends_on: serde_json::from_str(&r.get::<_, String>(8)?).unwrap_or_default(),
        tags: serde_json::from_str(&r.get::<_, String>(9)?).unwrap_or_default(),
        note: r.get(10)?,
        created_at: parse_dt(&r.get::<_, String>(11)?),
        updated_at: parse_dt(&r.get::<_, String>(12)?),
    })
}
