# railway-free-nodes

Node web app listening on `PORT` (default 8080).

- `GET /` returns `ok`
- `GET /sub` returns a base64-encoded subscription built from `nodes.json`
- `WS /ws` accepts VLESS over WebSocket (TCP)

Start: `npm start`
