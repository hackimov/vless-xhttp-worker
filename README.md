# VLESS over XHTTP (packet-up) on Cloudflare Workers

Experimental first port of the AlwaysData Xray setup to a Worker + Durable Object.
It targets the Xray XHTTP packet-up wire layout: `POST /<path>/<session-id>/<seq>` for uplink and `GET /<path>/<session-id>` for the streaming downlink.

## Important status

This is an experimental compatibility prototype, not a production-ready Xray server. It implements the basic VLESS TCP path and DNS-over-HTTPS for VLESS UDP/53. It does not yet implement all Xray XHTTP options (custom session/sequence placement, alternate upload methods, padding validation/obfuscation, all CORS/preflight variants, or every Xray version's evolving behavior). Test with a disposable client profile first. Do not remove your working WS Worker until verified.

## Requirements

- Cloudflare account with Workers and Durable Objects enabled.
- Node.js 20+ and npm.
- A Worker route/domain or `workers.dev` hostname enabled.

## Install

```bash
npm install
npx wrangler login
npx wrangler secret put UUID
```

Paste a UUID in standard form when prompted. Optional:

```bash
npx wrangler secret put PROXYIP
```

`PROXYIP` is an optional TCP fallback hostname/IP. `XHTTP_PATH` and `DOH_URL` are configured in `wrangler.jsonc`.

## Local development

```bash
npm run typecheck
npm run dev
```

Durable Objects local emulation is provided by Wrangler. Use a real Xray-based client profile against the local endpoint only for protocol debugging; TLS and CDN behavior should be validated after deployment.

## Deploy

```bash
npx wrangler deploy
```

If you use a custom domain, attach it to the Worker in Cloudflare. TLS is terminated at Cloudflare Edge. The client profile uses:

- protocol: `vless`
- encryption: `none`
- security: `tls`
- transport: `xhttp`
- mode: `packet-up`
- path: `/api/v3/events`
- port: `443`
- UUID: the secret configured above

The server side accepts the packet-up request pattern. The original AlwaysData `start.sh` config uses XHTTP `mode: auto`; `setup.sh` puts `mode=packet-up` in the generated client link.

## Notes

- Keep the path private/random if desired; changing `XHTTP_PATH` requires changing the client profile too.
- The Worker returns the local decoy page on `/` and 404 for unrelated paths. `DECOY_URL` can be set as a plain Worker variable to proxy GET/HEAD requests to another site.
- `PROXYIP` is only a fallback in this prototype; it is not a general-purpose Cloudflare IP bypass mechanism.
- Cloudflare Workers TCP sockets have platform restrictions and quotas. Review the current Cloudflare TCP Sockets and Workers Limits documentation before relying on this for sustained traffic.
