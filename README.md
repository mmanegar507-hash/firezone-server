# FIREZONE PRO — Real-Time WebSocket Server

Handles low-latency real-time rooms, 20 Hz position relay, instant hits/kills, chat, and invites in RAM (zero database writes during live combat).

## 1. Local Test
```bash
npm install
npm start
```
Health check: `http://localhost:3001/health`

## 2. Free Cloud Deploy (Render / Fly.io / Oracle Always Free VPS)
- Deploy this folder directly using the included `Dockerfile`.
- Start command: `npm start`

## 3. Scaling to 100,000+ Concurrent Players
- Run multiple server instances behind a Load Balancer (Nginx / Cloudflare / Kubernetes).
- Install Redis packages: `npm install redis @socket.io/redis-adapter`
- Set env var: `REDIS_URL=redis://your-redis-host:6379`
