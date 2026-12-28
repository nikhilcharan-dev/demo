const formats = new Map();

function formatFor(currency) {
  let entry = formats.get(currency);
  if (!entry) {
    const format = new Intl.NumberFormat('en-IN', { style: 'currency', currency, currencyDisplay: 'code' });
    entry = { format, divisor: 10 ** format.resolvedOptions().maximumFractionDigits };
    formats.set(currency, entry);
  }
  return entry;
}

/** Amounts are stored in minor units (paise, cents), never as decimals. */
export function formatMoney(amountMinor, currency) {
  const { format, divisor } = formatFor(currency);
  return format.format(Number(amountMinor) / divisor).replaceAll('\u00a0', ' ');
}
