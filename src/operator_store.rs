use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

use crate::store::Store;

#[derive(Clone, Copy, Deserialize, PartialEq, Serialize, sqlx::Type)]
#[serde(rename_all = "lowercase")]
#[sqlx(type_name = "text", rename_all = "lowercase")]
pub(crate) enum Role {
    Owner,
    Viewer,
    Editor,
    Archive,
    Credentials,
}

#[derive(Clone, Serialize)]
pub(crate) struct Operator {
    pub(crate) name: String,
    pub(crate) role: Role,
}

impl Store {
    pub(crate) async fn operator(&self, digest: &[u8]) -> Result<Option<Operator>, sqlx::Error> {
        sqlx::query_as::<_, (String, Role)>(
            "SELECT name, role FROM orbigate_operators WHERE digest = $1 AND NOT disabled",
        )
        .bind(digest)
        .fetch_optional(&self.0)
        .await
        .map(|row| row.map(|(name, role)| Operator { name, role }))
    }

    pub(crate) async fn operators(&self) -> Result<Vec<Value>, sqlx::Error> {
        sqlx::query_scalar(
            "SELECT jsonb_build_object('id', id, 'name', name, 'role', role, 'disabled', disabled)
             FROM orbigate_operators ORDER BY name",
        )
        .fetch_all(&self.0)
        .await
    }

    pub(crate) async fn add_operator(
        &self,
        id: &str,
        name: &str,
        role: Role,
        digest: &[u8],
    ) -> Result<bool, sqlx::Error> {
        Ok(sqlx::query(
            "INSERT INTO orbigate_operators (id, name, role, digest) VALUES ($1, $2, $3, $4)
             ON CONFLICT (name) DO NOTHING",
        )
        .bind(id)
        .bind(name)
        .bind(role)
        .bind(digest)
        .execute(&self.0)
        .await?
        .rows_affected()
            == 1)
    }

    pub(crate) async fn revoke_operator(&self, id: &str) -> Result<bool, sqlx::Error> {
        Ok(
            sqlx::query("UPDATE orbigate_operators SET disabled = true WHERE id = $1")
                .bind(id)
                .execute(&self.0)
                .await?
                .rows_affected()
                == 1,
        )
    }

    pub(crate) async fn begin_audit(
        &self,
        actor: &str,
        action: &str,
        subject: Option<&str>,
    ) -> Result<String, sqlx::Error> {
        let id = Uuid::new_v4().to_string();
        sqlx::query(
            "INSERT INTO orbigate_admin_audit (id, actor, action, subject) VALUES ($1, $2, $3, $4)",
        )
        .bind(&id)
        .bind(actor)
        .bind(action)
        .bind(subject)
        .execute(&self.0)
        .await?;
        Ok(id)
    }

    pub(crate) async fn finish_audit(
        &self,
        id: &str,
        status: u16,
        subject: Option<&str>,
    ) -> Result<(), sqlx::Error> {
        sqlx::query("UPDATE orbigate_admin_audit SET status = $2, subject = COALESCE($3, subject) WHERE id = $1")
            .bind(id)
            .bind(i32::from(status))
            .bind(subject)
            .execute(&self.0)
            .await?;
        Ok(())
    }

    pub(crate) async fn audit(&self) -> Result<Vec<Value>, sqlx::Error> {
        sqlx::query_scalar(
            "SELECT jsonb_build_object('id', id, 'occurred_at', occurred_at, 'actor', actor,
                'action', action, 'subject', subject, 'status', status, 'details', details)
             FROM orbigate_admin_audit ORDER BY occurred_at DESC, id DESC LIMIT 100",
        )
        .fetch_all(&self.0)
        .await
    }
}
