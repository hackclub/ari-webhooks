-- +goose Up
-- Ships with Lapse clips that are still open were captured before the synced
-- Lapse heartbeats were left out of Hackatime, so their recordings may be paid
-- twice. Queue the same re-capture the review screen's resync button runs: it
-- only refreshes evidence and never settles a ship. The handler skips anything
-- that is no longer pending or held for second pass by the time it runs, and a
-- ship that already has a live reenrich job keeps that one.
insert into ariw.job (kind, "submissionId", "runAt")
select 'reenrich', s.id, now()
from "Submission" s
join "Program" p on p.id = s."programId"
where s.status::text in ('pending', 'secondpass')
  and p.status::text <> 'ARCHIVED'
  and exists (select 1 from "ElapsedClip" c where c."submissionId" = s.id)
on conflict (kind, "submissionId") where status in ('due', 'running') do nothing;

-- +goose Down
-- nothing to undo: a queued re-capture only refreshes evidence
select 1;
