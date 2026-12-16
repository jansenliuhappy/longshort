const crypto = require('crypto');

const ALLOWED_PREFIXES = [
  'https://open.larksuite.com/open-apis/bot/v2/hook/',
  'https://open.feishu.cn/open-apis/bot/v2/hook/',
  'https://hooks.slack.com/services/',
];

const EXPECTED_HASH = '4c617e204d9c1bf3abcb445df3a808c9f5c18c18668b29c3399d38946bc35bd8';

function verifyPassword(pw) {
  const h = crypto.createHash('sha256').update(String(pw || '')).digest('hex');
  return h === EXPECTED_HASH;
}

module.exports = async (req, res) => {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Methods', 'POST, OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type');

  if (req.method === 'OPTIONS') {
    return res.status(204).end();
  }
  if (req.method !== 'POST') {
    return res.status(405).json({ error: 'Method not allowed' });
  }

  try {
    const body = typeof req.body === 'string' ? JSON.parse(req.body) : (req.body || {});
    if (!verifyPassword(body.password)) {
      return res.status(403).json({ error: '口令错误，无权推送' });
    }

    const webhookUrl = String(body.webhookUrl || '').trim();
    if (!ALLOWED_PREFIXES.some(p => webhookUrl.startsWith(p))) {
      return res.status(400).json({ error: '仅支持合法的 Lark / 飞书 / Slack Webhook 地址' });
    }

    const isSlack = webhookUrl.startsWith('https://hooks.slack.com/services/');
    const payload = isSlack
      ? { text: `*${String(body.title || '多空比雷达播报')}*\n${String(body.markdown || '').replace(/\*\*/g, '*')}` }
      : (body.payload || {
          msg_type: 'interactive',
          card: {
            header: {
              title: { tag: 'plain_text', content: String(body.title || '多空比监控测试通知') },
              template: body.isUrgent ? 'red' : 'orange',
            },
            elements: [{ tag: 'markdown', content: String(body.markdown || '测试连接成功') }],
          },
        });

    const upstream = await fetch(webhookUrl, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(payload),
    });
    const text = await upstream.text();
    res.setHeader('Content-Type', 'application/json');
    if (isSlack) {
      return res.status(upstream.status).json({ ok: upstream.ok, raw: text });
    }
    return res.status(upstream.status).send(text);
  } catch (err) {
    return res.status(502).json({ error: String(err) });
  }
};
