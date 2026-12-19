const ZONE = 'Asia/Jakarta';

const clock = new Intl.DateTimeFormat('id-ID', { timeZone: ZONE, hour: '2-digit', minute: '2-digit', second: '2-digit', hourCycle: 'h23' });
const dateTime = new Intl.DateTimeFormat('id-ID', { timeZone: ZONE, day: 'numeric', month: 'short', year: 'numeric', hour: '2-digit', minute: '2-digit', second: '2-digit', hourCycle: 'h23' });
const day = new Intl.DateTimeFormat('en-CA', { timeZone: ZONE });

/** Groups digits the Indonesian way without passing the price through a floating-point number. */
export function formatDecimal(value: string): string {
  const [whole = '0', fraction] = value.split('.');
  const grouped = whole.replace(/\B(?=(\d{3})+(?!\d))/g, '.');
  return fraction ? `${grouped},${fraction}` : grouped;
}

export function formatPrice(value: string, currency: string): string {
  return currency === 'IDR' ? `Rp${formatDecimal(value)}` : `${formatDecimal(value)} ${currency}`;
}

/** Time alone for today in Jakarta, otherwise with the date. */
export function formatTime(at: string | number, now: number): string {
  const date = new Date(at);
  return day.format(date) === day.format(now) ? clock.format(date).replaceAll('.', ':') : formatDateTime(at);
}

export function formatDateTime(at: string | number): string {
  const date = new Date(at);
  const text = dateTime.format(date);
  const time = clock.format(date);
  // Indonesian formatting separates time with full stops, which reads like a decimal number here.
  return text.replace(time, time.replaceAll('.', ':'));
}

export function formatAge(ms: number): string {
  const seconds = Math.max(0, Math.floor(ms / 1000));
  if (seconds < 1) return 'baru saja';
  if (seconds < 60) return `${seconds} detik lalu`;
  const minutes = Math.floor(seconds / 60);
  if (minutes < 60) return `${minutes} menit lalu`;
  const hours = Math.floor(minutes / 60);
  return hours < 24 ? `${hours} jam lalu` : `${Math.floor(hours / 24)} hari lalu`;
}

const names: Record<string, string> = { indodax: 'Indodax', binance: 'Binance', tokocrypto: 'Tokocrypto' };

export function exchangeName(id: string): string {
  return names[id] ?? id;
}
