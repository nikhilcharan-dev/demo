const TABLES = ['subscriptions', 'invoices'];

/**
 * Returns the jobs that left no row, as failures. A join that finds nothing is not an error in
 * SQL, so without this a paid customer could be skipped with no trace.
 */
export async function missingFrom(pool, table, items) {
  if (!TABLES.includes(table)) throw new Error(`Unknown table ${table}`);
  const { rows } = await pool.query({
    name: `missing-${table}`,
    text: `select t.i::int - 1 as index from unnest($1::uuid[], $2::uuid[]) with ordinality as t(tenant_id, payment_id, i)
      where (select 1 from ${table} x where x.tenant_id = t.tenant_id and x.payment_id = t.payment_id limit 1) is null`,
    values: [items.map((item) => item.tenantId), items.map((item) => item.paymentId)],
  });
  return rows.map(({ index }) => ({ item: items[index], error: new Error(`no row in ${table}: is the plan missing?`) }));
}
