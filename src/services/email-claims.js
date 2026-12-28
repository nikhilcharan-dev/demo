/** Longer than any send can take, so a claim this old belongs to a worker that is gone. */
export const CLAIM_SECONDS = 60;

const CLAIM = {
  name: 'emails-claim',
  text: `
    insert into emails_sent (tenant_id, payment_id, template, status, claimed_at)
    select a, b, c, 'sending', now() from unnest($1::uuid[], $2::uuid[], $3::text[]) as t(a, b, c) order by a, b, c
    on conflict (tenant_id, payment_id, template) do update set claimed_at = now()
      where emails_sent.status = 'sending' and emails_sent.claimed_at < now() - make_interval(secs => ${CLAIM_SECONDS})
    returning tenant_id, payment_id, template, xmax <> 0 as taken_over`,
};
const SENT = {
  name: 'emails-sent',
  text: `update emails_sent e set status = 'sent', sent_at = now() from unnest($1::uuid[], $2::uuid[], $3::text[]) as t(a, b, c)
    where e.tenant_id = a and e.payment_id = b and e.template = c`,
};
const RELEASE = {
  name: 'emails-release',
  text: "delete from emails_sent where tenant_id = $1 and payment_id = $2 and template = $3 and status = 'sending'",
};

const keyOf = (row) => `${row.tenant_id}/${row.payment_id}/${row.template}`;
const columns = (rows) => [rows.map((r) => r.tenant_id), rows.map((r) => r.payment_id), rows.map((r) => r.template)];

/**
 * Reserves emails for this worker. For each row it returns "new", "unknown" when a worker died
 * while sending it, or "taken" when it is already sent or another worker is sending it now.
 */
export async function claimEmails(pool, rows) {
  // The same email twice in one group: the first one gets it.
  const wanted = new Map(rows.map((row) => [keyOf(row), row]));
  const { rows: claimed } = await pool.query({ ...CLAIM, values: columns([...wanted.values()]) });
  const results = new Map(claimed.map((row) => [keyOf(row), row.taken_over ? 'unknown' : 'new']));
  return rows.map((row) => {
    const result = results.get(keyOf(row)) ?? 'taken';
    results.delete(keyOf(row));
    return result;
  });
}

export const markSent = (pool, rows) => pool.query({ ...SENT, values: columns(rows) });

export const releaseEmail = (pool, row) => pool.query({ ...RELEASE, values: [row.tenant_id, row.payment_id, row.template] });

/**
 * Sends one email at most once. If an earlier worker died while sending it, the mail server is
 * asked first. When the outcome of a send is unknown the claim stays, so the next try asks too.
 * An email that is no longer wanted is not sent, but a claim left on it is still settled.
 * Returns true when the mail server has the email, so the caller must mark it as sent.
 */
export async function sendOnce({ wanted = true, claim, wasAccepted, send, release }) {
  const state = await claim();
  if (state === 'taken') {
    throw Object.assign(new Error('another worker may be sending this email'), { transient: true, retryInMs: 30_000 });
  }
  if (state === 'new' || !(await wasAccepted())) {
    if (!wanted) {
      await release();
      return false;
    }
    try {
      await send();
    } catch (error) {
      // An answer from the mail server means it refused the email. No answer means we cannot know.
      if (error.responseCode) await release();
      throw error;
    }
  }
  return true;
}
