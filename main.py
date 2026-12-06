# COPYGOL777 — Backend (Render, Python FastAPI + WebSocket)
#
# App personal de Dole: señales de fútbol para copiar A MANO en BetMexico.
# Sin login, sin Supabase, sin Stripe, sin usuarios.
#
# Fuentes REALES, sin simulador ni datos de ejemplo:
#   1. Bet Better Open API (https://betbetter.world/api/) — gratis, sin llave,
#      licencia CC BY 4.0 (se da atribución en /api/salud y en el frontend).
#      Endpoint real verificado: /soccer/{liga}/picks?format=json&free=1
#      Devuelve picks del modelo con: game, gameTimeUtc, market, selection,
#      line, modelProbabilityPct, fairOdds, confidence, verdict, locked.
#      Solo los picks gratuitos (free=1); los bloqueados no vienen.
#   2. Picks manuales REALES que Dole cargue por POST /api/picks-manuales
#      (partido, liga, mercado, pronóstico, momio, tipster, hora de inicio).
#      Se guardan en picks-manuales.json, que empieza VACÍO ([]).
#
# REGLA DE ORO: nunca inventar señales. Sin pick real disponible, el
# backend responde lista vacía y el frontend muestra "Esperando señal...".
# Sin modo demo, sin datos de muestra, sin señales simuladas en ningún lado.

import asyncio
import json
import logging
import os
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

import httpx
from fastapi import FastAPI, WebSocket, WebSocketDisconnect, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("copygol777")

# ------------------------------------------------------------------ config
BETBETTER_BASE = os.getenv("BETBETTER_BASE", "https://betbetter.world").rstrip("/")
LIGAS = [l.strip() for l in os.getenv(
    "LIGAS",
    "epl,la-liga,bundesliga,serie-a,ligue-1,mls,brazil-serie-a,efl-championship",
).split(",") if l.strip()]
MIN_PROBABILIDAD = float(os.getenv("MIN_PROBABILIDAD_PCT", "55"))
POLL_INTERVAL = int(os.getenv("POLL_INTERVAL_SECONDS", "900"))  # 15 min
FRONTEND_URL = os.getenv("FRONTEND_URL", "")
PICKS_FILE = Path(os.getenv("PICKS_FILE", str(Path(__file__).parent / "picks-manuales.json")))

LIGAS_NOMBRE = {
    "epl": "Premier League (EPL)",
    "la-liga": "La Liga",
    "bundesliga": "Bundesliga",
    "serie-a": "Serie A",
    "ligue-1": "Ligue 1",
    "mls": "MLS",
    "brazil-serie-a": "Brasileirão",
    "efl-championship": "EFL Championship",
}

# Mercados del modelo Bet Better -> nombre en español que ve Dole.
MERCADO_ES = {
    "Head to Head": "1X2",
    "Total Goals": "Más/Menos goles",
    "Both Teams to Score": "Ambos anotan",
    "Shots on Target": "Tiros a puerta",
    "Spread": "Hándicap",
    "Total Points": "Total de puntos",
}

UA = {"User-Agent": "COPYGOL777/1.0 (+https://betbetter.world/api/)"}

app = FastAPI(title="COPYGOL777 backend")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["GET", "POST", "DELETE"],
    allow_headers=["*"],
)

inicio = datetime.now(timezone.utc)

estado: dict[str, Any] = {
    "senales": [],          # lista ordenada por hora de inicio (solo futuro)
    "modelo": [],           # último fetch de Bet Better (sin manuales)
    "fuentes": {},          # por liga: ok/error + detalle
    "llamadas_betbetter": 0,
    "ultima_actualizacion": None,
    "senales_vistas": set(),  # ids ya difundidos (para detectar señal nueva)
}


# ------------------------------------------------------------------ ayuda
def _a_float(v: Any) -> Optional[float]:
    try:
        return float(v) if v is not None else None
    except (TypeError, ValueError):
        return None


def _parse_fecha(s: Any) -> Optional[datetime]:
    if not isinstance(s, str) or not s.strip():
        return None
    try:
        dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
        return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
    except ValueError:
        return None


def _partido_local_vs_visitante(game: str) -> str:
    """Bet Better escribe el partido como 'Visitante @ Local'.
    Lo mostramos como 'Local vs Visitante'."""
    if " @ " in game:
        visitante, local = [p.strip() for p in game.split(" @ ", 1)]
        return f"{local} vs {visitante}"
    return game.strip()


def _pronostico_texto(market: str, selection: str, line: Any) -> str:
    sel = (selection or "").strip()
    if market == "Total Goals":
        if sel.lower() == "over":
            return f"Más de {line} goles" if line is not None else "Más goles"
        if sel.lower() == "under":
            return f"Menos de {line} goles" if line is not None else "Menos goles"
    if market == "Both Teams to Score":
        return {"yes": "Sí", "no": "No"}.get(sel.lower(), sel)
    if line is not None:
        return f"{sel} (línea {line})"
    return sel


def _id_estable(*partes: str) -> str:
    base = "|".join(p.strip().lower() for p in partes if p)
    return "bb-" + str(abs(hash(base)) % 10**12)


# ------------------------------------------------------- picks manuales
def cargar_manuales() -> list[dict]:
    try:
        data = json.loads(PICKS_FILE.read_text(encoding="utf-8"))
        return data if isinstance(data, list) else []
    except (FileNotFoundError, json.JSONDecodeError):
        return []


def guardar_manuales(picks: list[dict]) -> None:
    tmp = PICKS_FILE.with_suffix(".tmp")
    tmp.write_text(json.dumps(picks, ensure_ascii=False, indent=2), encoding="utf-8")
    tmp.replace(PICKS_FILE)


def normalizar_manual(p: dict) -> Optional[dict]:
    hora = _parse_fecha(p.get("hora_inicio"))
    if hora is None:
        return None
    momio = _a_float(p.get("momio"))
    if momio is None or momio <= 1.0:
        return None
    return {
        "id": str(p.get("id") or ("manual-" + uuid.uuid4().hex[:10])),
        "partido": str(p.get("partido", "")).strip(),
        "liga": str(p.get("liga", "")).strip(),
        "mercado": str(p.get("mercado", "")).strip(),
        "pronostico": str(p.get("pronostico", "")).strip(),
        "momio": round(momio, 2),
        "momio_tipo": "betmexico",
        "probabilidad": _a_float(p.get("probabilidad")),
        "confianza": (p.get("confianza") or None),
        "tipster": str(p.get("tipster", "")).strip(),
        "fuente": "Manual",
        "origen": "manual",
        "hora_inicio": hora.isoformat(),
        "creado_en": str(p.get("creado_en") or datetime.now(timezone.utc).isoformat()),
    }


# ------------------------------------------------------- Bet Better API
def normalizar_betbetter(liga: str, pick: dict) -> Optional[dict]:
    if pick.get("locked"):
        return None
    prob = _a_float(pick.get("modelProbabilityPct"))
    if prob is None or prob < MIN_PROBABILIDAD:
        return None
    hora = _parse_fecha(pick.get("gameTimeUtc"))
    if hora is None or hora <= datetime.now(timezone.utc):
        return None  # solo partidos que todavía no empiezan
    momio = _a_float(pick.get("fairOdds"))
    if momio is None or momio <= 1.0:
        return None
    market = str(pick.get("market") or "").strip()
    selection = str(pick.get("selection") or "").strip()
    game = str(pick.get("game") or "").strip()
    if not game or not selection:
        return None
    return {
        "id": _id_estable(liga, game, market, selection, str(pick.get("line"))),
        "partido": _partido_local_vs_visitante(game),
        "liga": LIGAS_NOMBRE.get(liga, liga),
        "mercado": MERCADO_ES.get(market, market),
        "pronostico": _pronostico_texto(market, selection, pick.get("line")),
        "momio": round(momio, 2),
        "momio_tipo": "justo",  # momio justo del modelo, NO el de BetMexico
        "probabilidad": round(prob, 1),
        "confianza": pick.get("confidence"),
        "tipster": "Bet Better (modelo)",
        "fuente": "Bet Better (modelo)",
        "origen": "betbetter",
        "hora_inicio": hora.isoformat(),
        "creado_en": datetime.now(timezone.utc).isoformat(),
    }


async def fetch_betbetter(client: httpx.AsyncClient) -> list[dict]:
    """Lee los picks gratuitos de cada liga de fútbol. Devuelve solo
    picks reales que pasan el filtro. Si la API falla, lista vacía:
    nunca se inventa nada."""
    senales: list[dict] = []
    for liga in LIGAS:
        url = f"{BETBETTER_BASE}/soccer/{liga}/picks"
        try:
            estado["llamadas_betbetter"] += 1
            r = await client.get(url, params={"format": "json", "free": "1"},
                                 headers=UA, timeout=25.0)
            if r.status_code != 200:
                estado["fuentes"][liga] = {"estado": "error",
                                           "detalle": f"HTTP {r.status_code}"}
                log.warning("Bet Better %s HTTP %s", liga, r.status_code)
                continue
            data = r.json()
            picks = data.get("picks") or []
            validas = [s for s in (normalizar_betbetter(liga, p) for p in picks)
                       if s is not None]
            estado["fuentes"][liga] = {
                "estado": "ok",
                "detalle": f"{len(validas)} picks válidos de {len(picks)} libres",
            }
            senales.extend(validas)
        except Exception as e:  # noqa: BLE001 - una liga caída no tumba las demás
            estado["fuentes"][liga] = {"estado": "error", "detalle": str(e)[:120]}
            log.warning("Bet Better %s error: %s", liga, e)
    return senales


def mezclar_senales(modelo: list[dict]) -> list[dict]:
    """Modelo + manuales reales, solo con inicio futuro, orden por inicio."""
    ahora = datetime.now(timezone.utc)
    todas = list(modelo)
    for p in cargar_manuales():
        n = normalizar_manual(p)
        if n is None:
            continue
        if _parse_fecha(n["hora_inicio"]) <= ahora:
            continue
        todas.append(n)
    vistas: dict[str, dict] = {}
    for s in todas:
        vistas.setdefault(s["id"], s)
    return sorted(vistas.values(), key=lambda s: s["hora_inicio"])


# ------------------------------------------------------------------ WS
class GestorWS:
    def __init__(self) -> None:
        self.activos: set[WebSocket] = set()

    async def conectar(self, ws: WebSocket) -> None:
        await ws.accept()
        self.activos.add(ws)

    def desconectar(self, ws: WebSocket) -> None:
        self.activos.discard(ws)

    async def difundir(self, mensaje: dict) -> None:
        muertos = []
        for ws in list(self.activos):
            try:
                await ws.send_json(mensaje)
            except Exception:  # noqa: BLE001
                muertos.append(ws)
        for ws in muertos:
            self.activos.discard(ws)


gestor = GestorWS()


async def refrescar_mezcla() -> None:
    """Recalcula la lista (modelo + manuales) y difunde si cambió
    la señal principal (la de inicio más próximo)."""
    nuevas = mezclar_senales(estado["modelo"])
    anterior = estado["senales"][0]["id"] if estado["senales"] else None
    estado["senales"] = nuevas
    estado["ultima_actualizacion"] = datetime.now(timezone.utc).isoformat()
    actual = nuevas[0]["id"] if nuevas else None
    if actual and actual != anterior and actual not in estado["senales_vistas"]:
        estado["senales_vistas"].add(actual)
        await gestor.difundir({"tipo": "senal", "senal": nuevas[0]})
        log.info("Señal nueva difundida: %s", nuevas[0]["partido"])
    elif not nuevas and anterior:
        await gestor.difundir({"tipo": "sin_senal"})


async def actualizar_senales(client: httpx.AsyncClient) -> None:
    """Un ciclo: lee Bet Better y refresca la mezcla."""
    estado["modelo"] = await fetch_betbetter(client)
    await refrescar_mezcla()


async def bucle_poll() -> None:
    await asyncio.sleep(5)
    while True:
        try:
            # trust_env=False: el entorno local tiene variables de proxy
            # (NO_PROXY con IPv6 entre corchetes) que httpx no puede
            # parsear y tumbaban el cliente. Pero SIN proxy no hay salida
            # a internet en esta VM (el egress es un proxy). Solución:
            # leer el proxy del entorno y pasarlo explícito; en Render
            # no hay proxy y la conexión es directa.
            # Con proxy, además, hay que verificar con el almacén de CA
            # del sistema (/etc/ssl/certs/ca-certificates.crt), porque
            # el proxy hace interceptación TLS con su propia CA, que no
            # está en el paquete certifi que usa httpx por defecto.
            proxy = os.getenv("HTTPS_PROXY") or os.getenv("https_proxy") or None
            verify: Any = True
            if proxy:
                for _cand in ("/etc/ssl/certs/ca-certificates.crt",
                              "/etc/ssl/certs/ca-bundle.crt"):
                    if Path(_cand).exists():
                        verify = _cand
                        break
            async with httpx.AsyncClient(trust_env=False, proxy=proxy,
                                         verify=verify) as client:
                await actualizar_senales(client)
        except Exception as e:  # noqa: BLE001 - el bucle nunca muere
            log.warning("ciclo poll error: %s", e)
        await asyncio.sleep(POLL_INTERVAL)


async def bucle_heartbeat() -> None:
    while True:
        await asyncio.sleep(55)
        await gestor.difundir({"tipo": "ping"})


@app.on_event("startup")
async def startup() -> None:
    asyncio.create_task(bucle_poll())
    asyncio.create_task(bucle_heartbeat())
    log.info("COPYGOL777 backend listo. Ligas: %s. Prob. mínima: %s%%",
             ",".join(LIGAS), MIN_PROBABILIDAD)


# ------------------------------------------------------------------ API
@app.get("/")
async def raiz() -> dict:
    return {
        "app": "COPYGOL777",
        "estado": "senal" if estado["senales"] else "esperando_senal",
        "mensaje": ("Señal en vivo" if estado["senales"]
                    else "Esperando señal..."),
        "senales_disponibles": len(estado["senales"]),
        "uptime_segundos": int((datetime.now(timezone.utc) - inicio).total_seconds()),
    }


@app.get("/api/salud")
async def salud() -> dict:
    return {
        "estado": "senal" if estado["senales"] else "esperando_senal",
        "mensaje": ("Señal en vivo" if estado["senales"]
                    else "Sin señal real por ahora: Esperando señal..."),
        "uptime_segundos": int((datetime.now(timezone.utc) - inicio).total_seconds()),
        "fuentes": {
            "betbetter": {
                "estado": "ok" if estado["fuentes"] else "sin_datos",
                "detalle": "API abierta, sin llave. CC BY 4.0 — Bet Better",
                "ligas": estado["fuentes"],
            },
            "manuales": {
                "estado": "ok",
                "detalle": f"{len(cargar_manuales())} picks manuales guardados",
            },
        },
        "llamadas_betbetter": estado["llamadas_betbetter"],
        "ultima_actualizacion": estado["ultima_actualizacion"],
        "senales_disponibles": len(estado["senales"]),
        "probabilidad_minima_pct": MIN_PROBABILIDAD,
        "atribucion": "Pronósticos del modelo: Bet Better — https://betbetter.world",
    }


@app.get("/api/senales")
async def senales() -> dict:
    return {
        "senales": estado["senales"],
        "total": len(estado["senales"]),
        "estado": "senal" if estado["senales"] else "esperando_senal",
        "mensaje": ("Señal en vivo" if estado["senales"]
                    else "Esperando señal..."),
        "actualizado": estado["ultima_actualizacion"],
    }


@app.get("/api/picks-manuales")
async def listar_manuales() -> dict:
    return {"picks": cargar_manuales(), "total": len(cargar_manuales())}


@app.post("/api/picks-manuales")
async def agregar_manual(req: Request):
    try:
        datos = await req.json()
    except Exception:
        return JSONResponse({"ok": False, "error": "JSON inválido"}, status_code=400)
    if not isinstance(datos, dict):
        return JSONResponse({"ok": False, "error": "Se espera un objeto JSON"},
                            status_code=400)
    # Validación: todos los campos obligatorios, momio real, inicio futuro.
    faltan = [c for c in ("partido", "liga", "mercado", "pronostico",
                          "momio", "tipster", "hora_inicio")
              if not str(datos.get(c) or "").strip()]
    if faltan:
        return JSONResponse(
            {"ok": False, "error": f"Faltan campos: {', '.join(faltan)}"},
            status_code=400)
    hora = _parse_fecha(datos.get("hora_inicio"))
    if hora is None:
        return JSONResponse(
            {"ok": False,
             "error": "hora_inicio inválida (usa ISO, ej. 2026-12-07T19:00:00Z)"},
            status_code=400)
    if hora <= datetime.now(timezone.utc):
        return JSONResponse(
            {"ok": False, "error": "hora_inicio debe ser futura: el partido ya empezó"},
            status_code=400)
    momio = _a_float(datos.get("momio"))
    if momio is None or momio <= 1.0:
        return JSONResponse({"ok": False, "error": "momio debe ser mayor que 1.00"},
                            status_code=400)
    pick = normalizar_manual({
        **datos,
        "id": "manual-" + uuid.uuid4().hex[:10],
        "creado_en": datetime.now(timezone.utc).isoformat(),
    })
    if pick is None:
        return JSONResponse({"ok": False, "error": "Pick inválido"}, status_code=400)
    picks = cargar_manuales()
    picks.append(pick)
    guardar_manuales(picks)
    await refrescar_mezcla()  # que aparezca enseguida, sin esperar el ciclo
    log.info("Pick manual agregado: %s (%s)", pick["partido"], pick["tipster"])
    return JSONResponse({"ok": True, "pick": pick}, status_code=201)


@app.delete("/api/picks-manuales/{pick_id}")
async def borrar_manual(pick_id: str):
    picks = cargar_manuales()
    nuevos = [p for p in picks if str(p.get("id")) != pick_id]
    if len(nuevos) == len(picks):
        return JSONResponse({"ok": False, "error": "Pick no encontrado"},
                            status_code=404)
    guardar_manuales(nuevos)
    await refrescar_mezcla()  # que desaparezca enseguida
    return {"ok": True, "eliminado": pick_id}


@app.websocket("/ws")
async def websocket_endpoint(ws: WebSocket):
    await gestor.conectar(ws)
    try:
        await ws.send_json({
            "tipo": "estado",
            "senales": estado["senales"],
            "estado": "senal" if estado["senales"] else "esperando_senal",
        })
        while True:
            await ws.receive_text()  # mantiene viva la conexión
    except WebSocketDisconnect:
        gestor.desconectar(ws)
    except Exception:  # noqa: BLE001
        gestor.desconectar(ws)
