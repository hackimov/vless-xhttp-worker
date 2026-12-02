import { VlessSession } from './session.js';

const PAGE = `<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Welcome</title><style>body{font-family:system-ui,sans-serif;max-width:40rem;margin:15vh auto;padding:0 1rem;color:#222}h1{font-weight:600}p{color:#555;line-height:1.5}</style></head><body><h1>Welcome</h1><p>This site is currently being updated. Please check back later.</p></body></html>`;

export { VlessSession };

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    const basePath = normalizeBasePath(env.XHTTP_PATH || '/api/v3/events');

    if (request.method === 'GET' || request.method === 'HEAD') {
      if (url.pathname === '/' || !url.pathname.startsWith(`${basePath}/`)) {
        return decoy(request, env, url);
      }
    }

    if (!url.pathname.startsWith(`${basePath}/`)) {
      return decoy(request, env, url);
    }

    if (!env.UUID || !isUuid(env.UUID)) {
      return new Response('Worker is not configured', { status: 500 });
    }

    // Xray packet-up layout: <base path>/<session id>/<sequence> for POST,
    // and <base path>/<session id> for the streaming GET.
    const suffix = url.pathname.slice(basePath.length + 1).split('/');
    const sessionId = suffix[0] || '';
    const seq = suffix.length > 1 ? suffix[1] : '';

    if (!/^[0-9a-fA-F-]{16,64}$/.test(sessionId) || suffix.length > 2) {
      return new Response('Not Found', { status: 404 });
    }

    if (request.method === 'POST') {
      if (!/^\d{1,12}$/.test(seq)) return new Response('Bad Request', { status: 400 });
    } else if (request.method === 'GET') {
      if (seq !== '') return new Response('Bad Request', { status: 400 });
    } else {
      return new Response('Method Not Allowed', { status: 405, headers: { Allow: 'GET, POST, HEAD' } });
    }

    const id = env.SESSIONS.idFromName(sessionId);
    const stub = env.SESSIONS.get(id);
    const forwarded = new Request(request, {
      headers: new Headers(request.headers),
    });
    forwarded.headers.set('x-vless-session-id', sessionId);
    if (seq !== '') forwarded.headers.set('x-vless-seq', seq);
    return stub.fetch(forwarded);
  },
};

function normalizeBasePath(path) {
  let value = String(path || '/api/v3/events');
  if (!value.startsWith('/')) value = `/${value}`;
  return value.replace(/\/+$/, '') || '/';
}

function isUuid(value) {
  return /^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i.test(String(value));
}

async function decoy(request, env, url) {
  const method = request.method;
  if (env.DECOY_URL && (method === 'GET' || method === 'HEAD')) {
    try {
      const target = new URL(env.DECOY_URL);
      target.pathname = url.pathname;
      target.search = url.search;
      const response = await fetch(target, {
        method,
        headers: {
          'user-agent': request.headers.get('user-agent') || 'Mozilla/5.0',
          accept: request.headers.get('accept') || '*/*',
        },
        redirect: 'manual',
      });
      return new Response(response.body, { status: response.status, headers: response.headers });
    } catch {
      // Fall through to the local decoy.
    }
  }
  if (url.pathname === '/' && (method === 'GET' || method === 'HEAD')) {
    return new Response(method === 'HEAD' ? null : PAGE, {
      status:  200,
      headers: { 'content-type': 'text/html;charset=utf-8', 'cache-control': 'public, max-age=3600' },
    });
  }
  return new Response('Not Found', { status: 404, headers: { 'content-type': 'text/plain;charset=utf-8' } });
}
