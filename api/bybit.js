const ALLOWED_PATHS = new Set([
  '/v5/market/instruments-info',
  '/v5/market/tickers',
  '/v5/market/account-ratio',
  '/v5/market/kline',
  '/v5/market/open-interest',
]);

module.exports = async (req, res) => {
  const path = String(req.query.path || '');
  if (!ALLOWED_PATHS.has(path)) {
    return res.status(400).json({ error: 'Path not allowed' });
  }
  const params = new URLSearchParams();
  for (const [k, v] of Object.entries(req.query)) {
    if (k !== 'path') params.append(k, Array.isArray(v) ? v[0] : String(v));
  }
  const qs = params.toString();
  const target = `https://api.bybit.com${path}${qs ? '?' + qs : ''}`;
  try {
    const upstream = await fetch(target, {
      headers: { 'User-Agent': 'Mozilla/5.0 (compatible; NDXPerpProxy/1.0)' },
    });
    const text = await upstream.text();
    res.setHeader('Access-Control-Allow-Origin', '*');
    res.setHeader('Content-Type', upstream.headers.get('content-type') || 'application/json');
    return res.status(upstream.status).send(text);
  } catch (err) {
    return res.status(502).json({ error: String(err) });
  }
};
