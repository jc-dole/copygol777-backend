# COPYGOL777 — Backend

FastAPI + WebSocket. Sin login, sin base de datos de usuarios, sin Stripe.

## Qué hace

- Lee picks REALES de fútbol de la API abierta y gratuita de Bet Better
  (`https://betbetter.world/api/`, sin llave, licencia CC BY 4.0):
  `GET /soccer/{liga}/picks?format=json&free=1` por cada liga en `LIGAS`.
  Solo picks con probabilidad del modelo >= `MIN_PROBABILIDAD_PCT`
  (default 55%) y con inicio futuro. El momio que muestra es el **momio
  justo del modelo**, no el de BetMexico.
- Sirve picks manuales REALES que Dole cargue (`POST /api/picks-manuales`).
  Se guardan en `picks-manuales.json`, que empieza **vacío** (`[]`).
- Si no hay ningún pick real, responde lista vacía y el frontend muestra
  "Esperando señal...". **Nunca inventa señales. Sin modo demo.**

## Endpoints

| Método | Ruta | Qué hace |
|---|---|---|
| GET | `/` | Estado general |
| GET | `/api/salud` | Estado, fuentes, llamadas a Bet Better, uptime |
| GET | `/api/senales` | Señales reales vigentes, ordenadas por inicio |
| GET | `/api/picks-manuales` | Picks manuales guardados |
| POST | `/api/picks-manuales` | Agrega un pick manual real (valida campos, momio > 1.00, inicio futuro) |
| DELETE | `/api/picks-manuales/{id}` | Borra un pick manual |
| WS | `/ws` | Difunde la señal nueva en vivo + ping cada 55 s |

Ejemplo de pick manual (POST con JSON):

```json
{
  "partido": "Real Madrid vs Barcelona",
  "liga": "La Liga",
  "mercado": "1X2",
  "pronostico": "Real Madrid",
  "momio": 2.10,
  "tipster": "Value Spread",
  "hora_inicio": "2026-12-07T20:00:00Z"
}
```

## Probar local

```bash
python3 -m venv .venv && .venv/bin/pip install -r requirements.txt
.venv/bin/uvicorn main:app --host 0.0.0.0 --port 8001
curl http://localhost:8001/api/salud
curl http://localhost:8001/api/senales
```

## Despliegue (cuando Dole lo pida)

- Render Frankfurt Free con `render.yaml` (servicio `copygol777-backend`).
  Variables en el panel de Render, no en el código.
- Repo GitHub: https://github.com/jc-dole/copygol777-backend (crear al desplegar).
