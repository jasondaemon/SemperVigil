BEGIN;
ALTER TABLE event_editorial_owner_approvals ADD COLUMN IF NOT EXISTS publish_at timestamptz;
CREATE OR REPLACE VIEW editorial_scheduled_build_ready AS
WITH latest AS (
    SELECT DISTINCT ON (r.slug) r.slug,r.revision_sha,r.draft_sha,r.author
    FROM event_followup_report_revisions r
    JOIN event_followup_watch w ON w.slug=r.slug AND w.active
    LEFT JOIN event_followup_served_reports s ON s.slug=r.slug
    WHERE r.predecessor_sha IS NOT DISTINCT FROM s.revision_sha
      AND r.report->>'publication_section'='editorial'
    ORDER BY r.slug,r.created_at DESC,r.revision_sha DESC
)
SELECT l.slug,l.revision_sha,a.publish_at
FROM latest l
JOIN event_followup_report_reviews v USING (revision_sha)
JOIN event_editorial_owner_approvals a USING (revision_sha)
WHERE v.decision='pass' AND v.reviewer<>l.author AND a.draft_sha=l.draft_sha AND a.publish_at<=now()
  AND EXISTS (
      SELECT 1 FROM articles art JOIN article_illustration_assignments assignment ON assignment.article_id=art.id
      WHERE art.source_id='event-illustration' AND art.stable_id=l.slug||':'||l.draft_sha
        AND assignment.published_at IS NOT NULL AND assignment.retired_at IS NULL
  );
COMMIT;
