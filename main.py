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
#   3. API-Football (https://v3.football.api-sports.io, llave solo en la
#      variable de entorno API_FOOTBALL_KEY) — SOLO el ganador previsto y
#      la línea de goles junto a cada pronóstico (endpoint /predictions).
#      API-Football NO publica un marcador exacto: su campo "goals" es
#      una línea de apuesta (ej. "-1.5"), no un resultado. Sin llave o si
#      la API no trae predicción, la señal sale sin pronóstico extra.
#
# REGLA DE ORO: nunca inventar señales. Sin pick real disponible, el
# backend responde lista vacía y el frontend muestra "Esperando señal...".
# Sin modo demo, sin datos de muestra, sin señales simuladas en ningún lado.

import asyncio
import hashlib
import json
import logging
import os
import re
import unicodedata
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

# API-Football (https://v3.football.api-sports.io) — SOLO para el ganador
# previsto y la línea de goles junto a cada pronóstico (endpoint
# /predictions). Llave SOLO en la variable de entorno API_FOOTBALL_KEY,
# NUNCA en el código. Plan gratis: 100 llamadas/día, sin tarjeta. Sin
# llave, las señales salen igual pero sin pronóstico extra. NUNCA se
# inventa un marcador ni un ganador.
API_FOOTBALL_KEY = os.getenv("API_FOOTBALL_KEY", "").strip()
API_FOOTBALL_BASE = "https://v3.football.api-sports.io"
AF_TTL_SEGUNDOS = 12 * 3600  # caché largo: 12 h por dato
AF_TTL_FALLO_SEGUNDOS = 3600  # si la llamada FALLA, reintento en 1 h
# (no 12 h: un error pasajero no debe dejar sin pronóstico extra todo el día,
# pero tampoco quemar la cuota reintentando cada 15 min).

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

# Cachés de API-Football (en memoria): nunca se llama dos veces por el
# mismo dato. Se guarda (expiración, valor): 12 h si la llamada salió
# bien, 1 h si falló.
af_fixtures_cache: dict[str, tuple[float, list]] = {}   # "YYYY-MM-DD" -> (expira, fixtures)
af_pred_cache: dict[int, tuple[float, Optional[str]]] = {}  # fixture_id -> (expira, "2-1" o None)
af_llamadas = 0
af_estado = "sin_llave"  # sin_llave | ok | error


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
    """ID estable de una señal a partir de sus datos (liga, partido,
    mercado, selección, línea). Debe ser EL MISMO en cada proceso y en
    cada reinicio: el hash() de Python cambia con cada arranque del
    proceso (PYTHONHASHSEED), así que con hash() el ID cambiaba cada vez
    que Render reiniciaba el servidor y el automático volvía a apostar
    el mismo partido como si fuera una señal nueva. hashlib.md5 es
    determinista: mismo pick, mismo ID, siempre."""
    base = "|".join(p.strip().lower() for p in partes if p)
    return "bb-" + hashlib.md5(base.encode("utf-8")).hexdigest()[:12]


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


# ------------------------------------------------------- API-Football
# SOLO el GANADOR PREVISTO y la LÍNEA DE GOLES junto a cada pronóstico.
# Presupuesto: 1 llamada por partido (endpoint /predictions) + 1 llamada
# al día para resolver los IDs de los partidos (/fixtures?date=). Todo
# con caché de 12 h: nunca se llama dos veces por el mismo dato. Sin
# llave o si la API falla o no trae predicción, la señal sale sin
# pronóstico extra. NUNCA se inventa un marcador ni un ganador.

def _norm_equipo(nombre: str) -> str:
    """Nombre de equipo normalizado para comparar: minúsculas, sin
    acentos ni puntuación, espacios simples."""
    n = unicodedata.normalize("NFKD", (nombre or "").lower())
    n = "".join(c for c in n if not unicodedata.combining(c))
    n = re.sub(r"[^a-z0-9 ]", " ", n)
    return re.sub(r"\s+", " ", n).strip()


def _similitud_equipo(a: str, b: str) -> int:
    """0 = nada, 1 = comparten palabra larga, 2 = un nombre contiene al
    otro, 3 = iguales. Los nombres del modelo y de API-Football no siempre
    son idénticos ('Newcastle United' vs 'Newcastle', 'AC Milan' vs
    'Milan', 'Atalanta BC' vs 'Atalanta')."""
    na, nb = _norm_equipo(a), _norm_equipo(b)
    if not na or not nb:
        return 0
    if na == nb:
        return 3
    if na in nb or nb in na:
        return 2
    ta = {t for t in na.split() if len(t) >= 5}
    tb = {t for t in nb.split() if len(t) >= 5}
    return 1 if ta & tb else 0


async def _af_get(client: httpx.AsyncClient, ruta: str,
                  params: dict) -> Optional[dict]:
    """Una llamada a API-Football. Devuelve el JSON o None si falla.
    Cuenta la llamada; un fallo nunca tumba las señales."""
    global af_llamadas, af_estado
    af_llamadas += 1
    try:
        r = await client.get(f"{API_FOOTBALL_BASE}{ruta}", params=params,
                             headers={"x-apisports-key": API_FOOTBALL_KEY,
                                      "User-Agent": "COPYGOL777/1.0"},
                             timeout=20.0)
        if r.status_code != 200:
            af_estado = "error"
            log.warning("API-Football %s HTTP %s", ruta, r.status_code)
            return None
        data = r.json()
        # La API responde HTTP 200 aunque la cuenta esté suspendida o sin
        # permiso: en ese caso trae errors.access y response vacío. Eso
        # NO es "ok": si no se detecta, /api/salud miente diciendo que
        # todo va bien mientras las señales salen sin pronóstico extra.
        if isinstance(data, dict) and data.get("errors"):
            af_estado = "error"
            log.warning("API-Football %s errors: %s", ruta, data.get("errors"))
            return None
        af_estado = "ok"
        return data
    except Exception as e:  # noqa: BLE001
        af_estado = "error"
        log.warning("API-Football %s error: %s", ruta, e)
        return None


async def _af_fixtures_fecha(client: httpx.AsyncClient, fecha: str) -> list:
    """Todos los partidos de una fecha (1 llamada al día, caché 12 h).
    Si la llamada falla, se cachea la lista vacía solo 1 h."""
    ahora = datetime.now(timezone.utc).timestamp()
    hit = af_fixtures_cache.get(fecha)
    if hit and ahora < hit[0]:
        return hit[1]
    data = await _af_get(client, "/fixtures", {"date": fecha})
    fixtures = (data or {}).get("response") or []
    ttl = AF_TTL_SEGUNDOS if data is not None else AF_TTL_FALLO_SEGUNDOS
    af_fixtures_cache[fecha] = (ahora + ttl, fixtures)
    return fixtures


def _buscar_fixture_id(fixtures: list, local: str, visitante: str,
                       hora: datetime) -> Optional[int]:
    """Encuentra el partido por nombres de equipos. Deben coincidir local
    Y visitante en el mismo fixture; si hay varios, gana el de inicio más
    cercano a la hora de la señal."""
    mejor = None
    mejor_puntos = -1
    mejor_diff: Optional[float] = None
    for f in fixtures:
        try:
            equipos = f.get("teams") or {}
            sl = _similitud_equipo(local, (equipos.get("home") or {}).get("name") or "")
            sv = _similitud_equipo(visitante, (equipos.get("away") or {}).get("name") or "")
        except Exception:  # noqa: BLE001
            continue
        if sl < 1 or sv < 1:
            continue
        puntos = sl + sv
        fh = _parse_fecha((f.get("fixture") or {}).get("date"))
        diff = abs((fh - hora).total_seconds()) if fh else 1e9
        if puntos > mejor_puntos or (puntos == mejor_puntos and
                                     (mejor_diff is None or diff < mejor_diff)):
            mejor = (f.get("fixture") or {}).get("id")
            mejor_puntos = puntos
            mejor_diff = diff
    return mejor


async def _af_prediccion(client: httpx.AsyncClient, fixture_id: int) -> Optional[dict]:
    """Ganador previsto y línea de goles para un partido (1 llamada, caché 12 h).
    API-Football NO publica un marcador exacto: su campo "goals" es una
    línea de apuesta (ej. "-1.5"), no un resultado, así que NUNCA se
    convierte en "2-1" ni en ningún marcador. Se devuelven solo el ganador
    previsto (winner.name) y la línea de goles (under_over, ej. "+1.5").
    Si la API responde bien pero no hay predicción, el None se cachea
    12 h; si la llamada FALLA, solo 1 h (para reintentarlo pronto)."""
    ahora = datetime.now(timezone.utc).timestamp()
    hit = af_pred_cache.get(fixture_id)
    if hit and ahora < hit[0]:
        return hit[1]
    prediccion = None
    data = await _af_get(client, "/predictions", {"fixture": fixture_id})
    try:
        resp = (data or {}).get("response") or []
        pred = (resp[0].get("predictions") or {})
        ganador = ((pred.get("winner") or {}).get("name") or "").strip()
        linea = str(pred.get("under_over") or "").strip()
        if ganador or linea:
            prediccion = {}
            if ganador:
                prediccion["ganador_previsto"] = ganador
            if linea:
                prediccion["linea_goles"] = linea
    except (IndexError, KeyError, TypeError, ValueError, AttributeError):
        prediccion = None
    ttl = AF_TTL_SEGUNDOS if data is not None else AF_TTL_FALLO_SEGUNDOS
    af_pred_cache[fixture_id] = (ahora + ttl, prediccion)
    return prediccion


async def enriquecer_analisis(client: Optional[httpx.AsyncClient],
                              senales: list[dict]) -> list[dict]:
    """Añade a cada señal analisis={"ganador_previsto": "...", "linea_goles": "+1.5"} (o None).
    Sin llave no se llama a nada: todas salen con analisis None."""
    resultado = []
    for s in senales:
        copia = dict(s)
        copia["analisis"] = None
        resultado.append(copia)
        if not API_FOOTBALL_KEY:
            continue
        partes = re.split(r"\s+vs\s+", str(s.get("partido") or ""),
                          maxsplit=1, flags=re.IGNORECASE)
        if len(partes) != 2:
            continue
        local, visitante = partes[0].strip(), partes[1].strip()
        hora = _parse_fecha(s.get("hora_inicio"))
        if hora is None:
            continue
        fixtures = await _af_fixtures_fecha(client, hora.strftime("%Y-%m-%d"))
        fid = _buscar_fixture_id(fixtures, local, visitante, hora)
        if not fid:
            continue
        prediccion = await _af_prediccion(client, fid)
        if prediccion:
            copia["analisis"] = prediccion
    return resultado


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


def crear_cliente_http() -> httpx.AsyncClient:
    """Cliente HTTP con el proxy del entorno (si lo hay) y el almacén de CA
    del sistema. En Render no hay proxy y la conexión es directa.
    trust_env=False: el entorno local tiene variables de proxy (NO_PROXY
    con IPv6 entre corchetes) que httpx no puede parsear y tumbaban el
    cliente. Pero SIN proxy no hay salida a internet en esta VM (el egress
    es un proxy). Solución: leer el proxy del entorno y pasarlo explícito.
    Con proxy, además, hay que verificar con el almacén de CA del sistema
    (/etc/ssl/certs/ca-certificates.crt), porque el proxy hace
    interceptación TLS con su propia CA, que no está en el paquete certifi
    que usa httpx por defecto."""
    proxy = os.getenv("HTTPS_PROXY") or os.getenv("https_proxy") or None
    verify: Any = True
    if proxy:
        for _cand in ("/etc/ssl/certs/ca-certificates.crt",
                      "/etc/ssl/certs/ca-bundle.crt"):
            if Path(_cand).exists():
                verify = _cand
                break
    return httpx.AsyncClient(trust_env=False, proxy=proxy, verify=verify)


async def refrescar_mezcla(client: Optional[httpx.AsyncClient] = None) -> None:
    """Recalcula la lista (modelo + manuales), añade el pronóstico extra
    si hay llave de API-Football, y difunde si cambió la señal principal
    (la de inicio más próximo)."""
    nuevas = mezclar_senales(estado["modelo"])
    # Siempre se enriquece: sin llave, cada señal lleva analisis=None
    # (sin llamar a nada); con llave, el pronóstico extra si lo hay.
    propio = False
    cli = client
    if cli is None and API_FOOTBALL_KEY:
        cli = crear_cliente_http()
        propio = True
    try:
        nuevas = await enriquecer_analisis(cli, nuevas)
    except Exception as e:  # noqa: BLE001 - sin pronóstico extra, pero con señales
        log.warning("enriquecer analisis error: %s", e)
    finally:
        if propio:
            await cli.aclose()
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
    await refrescar_mezcla(client)


async def bucle_poll() -> None:
    await asyncio.sleep(5)
    while True:
        try:
            async with crear_cliente_http() as client:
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
            "api_football": {
                "estado": af_estado,
                "detalle": (
                    "Sin llave API_FOOTBALL_KEY: las señales salen sin "
                    "pronóstico extra"
                    if af_estado == "sin_llave" else
                    "Ganador previsto y línea de goles junto a cada "
                    "pronóstico (endpoint /predictions)"
                    if af_estado == "ok" else
                    "API-Football con error: las señales salen sin "
                    "pronóstico extra"),
                "llamadas": af_llamadas,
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
