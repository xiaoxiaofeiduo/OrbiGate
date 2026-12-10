ALTER TABLE orbigate_admin_audit ADD COLUMN details jsonb;

CREATE UNIQUE INDEX orbigate_admin_audit_quota_release
    ON orbigate_admin_audit (subject)
    WHERE action = 'quota.reservation.release';
