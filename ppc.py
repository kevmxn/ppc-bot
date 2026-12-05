#!/usr/bin/env python3
"""
CPZ RULETAS Bot — v1 [estrategia CPZ sin Paridad · ruletas 221 · 222 · 223 · 224 de Pragmatic Play]
────────────────────────────────────────────────────────────────────────────
Misma estructura que el bot de Spaceman para Render: AsyncTeleBot (pyTelegramBotAPI) + Flask (/, /webhook, /health,
/ping) + webhook en Render (RENDER_EXTERNAL_URL) o polling en local + auto-ping + alias para gunicorn.
Hace falta el TOKEN del bot (BOT_TOKEN) y el ID del administrador (ADMIN_ID): no usa grupos ni canales, le responde a
cada usuario aprobado en su chat privado.

ESTRATEGIA (de cpz_ruletas.py, copiada sin cambios): cada señal = UNA entrada 2:1 (2 docenas o 2 columnas)
+ UNA entrada 1:1 (color o bajos/altos), con escalera de unidades por entrada (gana -> baja 1 · pierde -> sube 1).

FLUJO CON BOTONES (por chat):  Iniciar sesión → Ruleta → Capital inicial → Meta % → Stop loss % → Unidad → Iniciar.
  · Cada sesión tiene su propio motor, escalera y capital (varios usuarios pueden usar la misma mesa a la vez).
  · Hasta INTENTOS (2) por señal:  intento 1 gana -> «¡GANAMOS!» · intento 1 pierde -> se repite la entrada
    («INTENTO 2 de 2», con los niveles nuevos) · intento 2 -> «¡GANAMOS!» o «¡PERDIMOS!».
    Un intento cuenta como ganado si deja ganancia neta (lo cobrado en las 2 entradas supera lo apostado).
  · Meta cumplida, stop loss o capital insuficiente -> la sesión se detiene y el bot ofrece una nueva.

ACCESO (bot privado, con aprobación del administrador):
  · Quien no esté aprobado solo ve el botón «Solicitar acceso». El pedido le llega al admin con ✅ Aprobar / ❌ Rechazar.
  · Admin (ADMIN_ID): /pendientes · /usuarios (con botón para revocar) · /aprobar ID · /revocar ID · /exportar
  · Cualquiera: /id (muestra su ID numérico de Telegram; sirve para saber qué poner en ADMIN_ID).
  · Se guarda en DATA_DIR/acceso.json. Render gratis NO conserva archivos entre reinicios: usá /exportar y pegá el
    resultado en la variable USUARIOS_APROBADOS (se carga siempre al arrancar), o montá un disco y apuntá DATA_DIR a él.

RENDER (Web Service)
  Build:  pip install -r requirements.txt
  Start:  python main.py          (o: gunicorn main:app --workers 1 --threads 4 --timeout 120)
  Variables: BOT_TOKEN y ADMIN_ID (obligatorias; ADMIN_ID admite varios IDs separados por coma)
             opcionales: USUARIOS_APROBADOS, DATA_DIR, PING_MINUTOS (10), MAX_NIVEL (8), INTENTOS (2), ESPERA_GIROS (1)
  Usá un bot (token) propio para este servicio: el webhook de un token apunta a un solo servidor.
"""
from __future__ import annotations

import asyncio
import hashlib
import html
import json
import logging
import math
import os
import re
import signal
import sys
import threading
import time
from collections import OrderedDict, deque
from dataclasses import asdict, dataclass, field
from typing import Any, Callable, Deque, Dict, FrozenSet, List, Optional, Sequence, Set, Tuple

import aiohttp
from flask import Flask, request
from telebot import types
from telebot.async_telebot import AsyncTeleBot

BOT_VERSION = "v2"

# ─── LOGGING ──────────────────────────────────────────────────────────────────
logging.basicConfig(
    format='%(asctime)s [%(levelname)s] %(name)s: %(message)s',
    level=logging.INFO
)
logger = logging.getLogger("cpz")
log = logger


def _env_int(nombre: str, defecto: int) -> int:
    try:
        return int(float(os.environ.get(nombre, "") or defecto))
    except ValueError:
        return defecto


# ─── CONFIG — TELEGRAM (solo token) ───────────────────────────────────────────
# Configurar BOT_TOKEN como variable de entorno en Render. No pegues el token en el código si el repo es público.
_DEFAULT_BOT_TOKEN = "9079439623:AAE85yEACQt2gQKDBZaT9AhEa0S7GbSwvcs"
BOT_TOKEN = (os.environ.get("BOT_TOKEN") or os.environ.get("TELEGRAM_TOKEN") or _DEFAULT_BOT_TOKEN).strip()
if not BOT_TOKEN:
    sys.exit("Falta el token del bot de Telegram (variable de entorno BOT_TOKEN).")
WEBHOOK_SECRET = hashlib.sha256(BOT_TOKEN.encode()).hexdigest()[:32]     # Telegram lo manda en cada webhook

# ─── CONFIG — CPZ ─────────────────────────────────────────────────────────────
MAX_NIVEL = max(1, min(10, _env_int("MAX_NIVEL", 8)))                    # tope de la escalera
INTENTOS = max(1, _env_int("INTENTOS", 2))                               # intentos por señal
ESPERA_GIROS = max(0, _env_int("ESPERA_GIROS", 1))                       # giros en vivo antes de la 1ª señal
PING_MINUTOS = max(1, _env_int("PING_MINUTOS", 10))                      # Render duerme a los 15 min sin tráfico
RECV_TIMEOUT = 300                                                       # sin mensajes del WS en 5 min -> reconecta
ACTUALIZACIONES = ["message", "callback_query"]


# ─── CONFIG — ACCESO (quién puede usar el bot) ────────────────────────────────
def _ids_env(nombre: str, defecto: str = "") -> FrozenSet[int]:
    """'123, 456;789' -> {123, 456, 789}. Lo que no sea un número se ignora.
    Si la variable de entorno no está definida (o está vacía) se usa `defecto`."""
    return frozenset(int(x) for x in re.findall(r"\d+", os.environ.get(nombre, "") or defecto))


# Único administrador (ID numérico de Telegram). Si definís la variable de entorno ADMIN_ID, esa tiene prioridad.
_DEFAULT_ADMIN_ID = "8177358292"
ADMIN_IDS: FrozenSet[int] = _ids_env("ADMIN_ID", _DEFAULT_ADMIN_ID)   # administradores: siempre tienen acceso y aprueban al resto
PREAPROBADOS: FrozenSet[int] = _ids_env("USUARIOS_APROBADOS")   # aprobados fijos (sobreviven a los reinicios de Render)
DATA_DIR = os.environ.get("DATA_DIR", "").strip()               # carpeta de acceso.json (si hay disco persistente)
ACCESS_FILE = os.path.join(DATA_DIR or ".", "acceso.json")

# ----------------------------------------------------------------------------------------------------------
# Constantes de conexión
# ----------------------------------------------------------------------------------------------------------
WS_URL = "wss://dga.pragmaticplaylive.net/ws"
CASINO_ID = "ppcjd00000007254"
MONEDA = "USD"
MESAS: Dict[int, str] = {
    221: "Russian Roulette",
    222: "Deutsche Roulette",
    223: "Roulette Italia Tricolore",
    224: "Turkish Roulette",
}

EPS = 1e-9          # tolerancia de la meta / stop-loss (5.7 % exacto no se cumplía sin ella)
HIST_MAX = 300      # historial por mesa (CH en index.html)


def _r2(v: float) -> float:
    """Math.round(v*100)/100 de JavaScript (el .5 sube)."""
    return math.floor(v * 100 + 0.5) / 100


def _c(v: float) -> int:
    """Math.round(v*100) de JavaScript: centavos enteros."""
    return int(math.floor(v * 100 + 0.5))


# ----------------------------------------------------------------------------------------------------------
# Rueda y categorías (SIN Paridad)
# ----------------------------------------------------------------------------------------------------------
@dataclass(frozen=True)
class Categoria:
    clave: str                    # col | hl | doc | cl
    nombre: str
    grupo: int                    # 1 = pata 1:1 (A) · 2 = pata 2:1 (B)
    opciones: Tuple[str, ...]
    etiquetas: Tuple[str, ...]


CATEGORIAS: Dict[str, Categoria] = {
    "col": Categoria("col", "Color",    1, ("R", "N"),           ("ROJO", "NEGRO")),
    "hl":  Categoria("hl",  "Zona",     1, ("B", "A"),           ("1-18", "19-36")),
    "doc": Categoria("doc", "Docenas",  2, ("D1", "D2", "D3"),   ("1", "2", "3")),
    "cl":  Categoria("cl",  "Columnas", 2, ("C1", "C2", "C3"),   ("1", "2", "3")),
}
ORDEN: Tuple[str, ...] = ("col", "hl", "doc", "cl")      # el orden decide los empates
PATA = {1: "A", 2: "B"}


class Rueda:
    ROJOS: FrozenSet[int] = frozenset({1, 3, 5, 7, 9, 12, 14, 16, 18, 19, 21, 23, 25, 27, 30, 32, 34, 36})

    @classmethod
    def opcion_de(cls, cat: str, n: int) -> int:
        """Índice de la opción a la que pertenece n en la categoría (-1 = el 0 / fuera de rango)."""
        if not 1 <= n <= 36:
            return -1
        if cat == "col":
            return 0 if n in cls.ROJOS else 1
        if cat == "hl":
            return 0 if n <= 18 else 1
        if cat == "doc":
            return math.ceil(n / 12) - 1
        return (n % 3 or 3) - 1                                # columnas

    @classmethod
    def categorias(cls, n: int) -> Dict[str, str]:
        """Opción de cada categoría a la que pertenece n (vacío para el 0)."""
        if not 1 <= n <= 36:
            return {}
        return {c: CATEGORIAS[c].opciones[cls.opcion_de(c, n)] for c in ORDEN}


# ----------------------------------------------------------------------------------------------------------
# Algoritmos (Tabla de index.html) y zonas del cilindro
# ----------------------------------------------------------------------------------------------------------
class TablaAlgoritmos:
    """FILAS[n] = algoritmos a los que pertenece el número n; sufijo b = «b», r = «r» (excluido en modo 'p')."""
    IDS: Tuple[int, ...] = (0, 1, 2, 3, 5, 6, 7, 8)
    FILAS: Tuple[str, ...] = (
        "01235678", "01236", "0123578r", "01b2b3568", "12b35b6", "013b56", "678r", "012678", "01b358",
        "125r68r", "01358r", "01235r68r", "012358", "0367", "0125", "0b123b568r", "1b367", "0578", "268",
        "012b3b56", "0125", "01235b", "268", "01358", "1b3b567", "2578", "01235678", "03678r", "01235r78",
        "02678", "01235r6r8", "12b568r", "01235678", "01367", "5r678", "0b1b2358", "0b1236",
    )

    def __init__(self, modo: str = "p"):
        self.modo = modo
        self._t: List[Dict[str, str]] = [
            {tok[0]: (tok[1] if len(tok) > 1 else "p") for tok in re.findall(r"\d[br]?", fila)}
            for fila in self.FILAS
        ]

    def paga(self, a: int, n: int) -> bool:
        """isW(a, n): ¿el número n cuenta como «salida» del algoritmo a?"""
        v = self._t[n].get(str(a))
        if self.modo == "p":
            return v in ("p", "b")
        return v is None

    def numeros(self, a: int) -> List[int]:
        return [n for n in range(37) if self.paga(a, n)]

    def racha(self, a: int, hist: Sequence[int]) -> int:
        k = 0
        while k < len(hist) and self.paga(a, hist[-1 - k]):
            k += 1
        return k


@dataclass(frozen=True)
class GrupoCilindro:
    nombre: str
    etiqueta: str
    r: int                          # últimos r números dentro del grupo
    numeros: Tuple[int, ...]


class ZonasCilindro:
    GRUPOS: Tuple[GrupoCilindro, ...] = (
        GrupoCilindro("22", "22", 3, (26, 3, 35, 12, 28, 7, 29, 18, 22, 9, 31, 14, 20, 1, 33, 16, 24, 5)),
        GrupoCilindro("34", "34", 3, (32, 15, 19, 4, 21, 2, 25, 17, 34, 6, 27, 13, 36, 11, 30, 8, 23, 10)),
        GrupoCilindro("13·28", "28y13", 3, (17, 34, 6, 27, 13, 36, 11, 30, 8, 26, 3, 35, 12, 28, 7, 29, 18, 22)),
        GrupoCilindro("33·36", "33y36", 3, (34, 6, 27, 13, 36, 11, 30, 8, 23, 10, 5, 24, 16, 33, 1, 20, 14)),
        GrupoCilindro("4·33", "33y4", 4, (0, 32, 15, 19, 4, 21, 2, 25, 17, 16, 24, 5, 10, 23, 33, 1, 20, 14, 31, 9)),
        GrupoCilindro("28·4", "28y4", 4, (0, 7, 29, 18, 22, 9, 28, 12, 35, 3, 26, 32, 15, 19, 4, 21, 2, 25, 17)),
    )

    def activas(self, h: Sequence[int]) -> List[GrupoCilindro]:
        """Grupo activo: los últimos r números caen en él y su nivel acumulado (+1 dentro / -1 fuera) supera su EMA20."""
        if len(h) < 20:
            return []
        out: List[GrupoCilindro] = []
        for g in self.GRUPOS:
            if not all(n in g.numeros for n in h[-g.r:]):
                continue
            lc, v, lv = 0, 0, []
            for n in h:
                if n != 0:
                    lc = 1 if n in g.numeros else -1
                v += lc
                lv.append(v)
            e = sum(lv[:20]) / 20
            for i in range(20, len(lv)):
                e = (lv[i] - e) * 2 / 21 + e
            if lv[-1] > e:
                out.append(g)
        return out


# ----------------------------------------------------------------------------------------------------------
# Contexto de cada ronda
# ----------------------------------------------------------------------------------------------------------
@dataclass
class ZonaActiva:
    nombre: str
    numeros: List[int]


@dataclass
class AlgoritmoActivo:
    a: str
    k: int                          # racha actual
    numeros: List[int]              # números que pagan en ese algoritmo


@dataclass
class ContextoCpz:
    wt: Dict[str, float]            # peso reciente por «categoría:opción»
    ls: Dict[str, int]              # índice de la última salida por «categoría:opción» (dentro de la ventana)
    zonas: List[ZonaActiva]
    algs: List[AlgoritmoActivo]


@dataclass
class ConfigCpz:
    act: Dict[str, bool] = field(default_factory=lambda: {c: True for c in ORDEN})
    max_nivel: int = 8              # tope de la escalera (1-10)
    unidad: float = 1.0             # monto de 1 unidad de gestión
    nr: int = 3                     # racha mínima del algoritmo
    minb: int = 4                   # mínimo de números de la base
    ventana: int = 10               # giros de la tendencia (S.vw)
    decaimiento: float = 0.88
    modo: str = "p"                 # S.wm: 'p' = pagan los números del algoritmo

    def __post_init__(self) -> None:
        self.act = {c: bool(self.act.get(c, False)) for c in ORDEN}      # cualquier otra clave (p. ej. 'par') se ignora
        self.max_nivel = max(1, min(10, int(round(self.max_nivel or 8))))
        self.unidad = float(self.unidad) if self.unidad and float(self.unidad) > 0 else 1.0
        self.nr = max(1, int(round(self.nr or 3)))
        self.minb = max(1, int(round(self.minb or 4)))
        self.ventana = max(1, int(self.ventana or 10))


class ConstructorContexto:
    """cpzCtx() de index.html: tendencia por categoría + zonas activas + algoritmos con racha >= nr."""

    def __init__(self, cfg: ConfigCpz):
        self.cfg = cfg
        self.algoritmos = TablaAlgoritmos(cfg.modo)
        self.cilindro = ZonasCilindro()

    def construir(self, hist: Sequence[int]) -> ContextoCpz:
        f = list(hist)
        w = f[-self.cfg.ventana:]
        wt: Dict[str, float] = {}
        ls: Dict[str, int] = {}
        for ix, n in enumerate(w):
            for cat, opt in Rueda.categorias(n).items():
                k = f"{cat}:{opt}"
                wt[k] = wt.get(k, 0.0) + self.cfg.decaimiento ** (len(w) - 1 - ix)
                ls[k] = ix
        zonas = [ZonaActiva(g.etiqueta, list(g.numeros)) for g in self.cilindro.activas(f)]
        algs: List[AlgoritmoActivo] = []
        for a in TablaAlgoritmos.IDS:
            k = self.algoritmos.racha(a, f)
            if k >= self.cfg.nr:
                algs.append(AlgoritmoActivo(str(a), k, self.algoritmos.numeros(a)))
        return ContextoCpz(wt, ls, zonas, algs)


# ----------------------------------------------------------------------------------------------------------
# Motor CPZ (puerto de cpz.js)
# ----------------------------------------------------------------------------------------------------------
@dataclass
class Candidata:
    cat: str
    opts: Tuple[int, ...]
    nums: FrozenSet[int]
    base: float                     # probabilidad de azar de la opción (18/37 ó 24/37)
    ci: int
    pi: int


@dataclass
class Pata:
    cat: str
    opts: Tuple[int, ...]
    nums: FrozenSet[int]
    pr: float
    cov: float
    tr: float
    rec: int
    ci: int
    pi: int
    nb: int = 1                     # botones: 1 en 1:1, 2 en 2:1
    ua: int = 0                     # nivel congelado al armar

    @property
    def etiqueta(self) -> str:
        I = CATEGORIAS[self.cat]
        if I.grupo == 1:
            return I.etiquetas[self.opts[0]]
        return ("Docena " if self.cat == "doc" else "Columna ") + I.etiquetas[self.opts[0]] + " y " + I.etiquetas[self.opts[1]]


@dataclass
class Senal:
    alg: str
    racha: int
    pr: float
    nB: int
    patas: List[Pata]
    zonas: List[str] = field(default_factory=list)
    sq: int = 0


@dataclass
class Apuesta:
    cat: str
    nombre: str
    etiqueta: str
    pata: str                       # 'A' (1:1) | 'B' (2:1)
    nivel: int
    botones: int
    monto: float                    # total apostado en la pata
    pr: float
    sq: int
    armada: bool


@dataclass
class ResultadoApuesta:
    cat: str
    pata: str
    gana: bool
    nivel: int
    monto: float
    retorno: float


@dataclass
class ResultadoGiro:
    id: int
    gana: int
    pierde: int
    neto: float


class MotorCpz:
    def __init__(self, cfg: Optional[ConfigCpz] = None):
        self.configurar(cfg or ConfigCpz())
        self.reiniciar()

    # ---- configuración ----
    def configurar(self, cfg: ConfigCpz) -> None:
        self.cfg = cfg
        self.act = dict(cfg.act)
        self.max = cfg.max_nivel
        self.cu = cfg.unidad
        self.nr = cfg.nr
        self.minb = cfg.minb
        self._construir_candidatas()

    def _construir_candidatas(self) -> None:
        """Candidatas fijas: 1 lado (1:1) o 2 de 3 opciones (docenas / columnas)."""
        out: Dict[int, List[Candidata]] = {1: [], 2: []}
        for ci, k in enumerate(ORDEN):
            if not self.act[k]:
                continue
            I = CATEGORIAS[k]
            picks = [(0,), (1,)] if I.grupo == 1 else [(0, 1), (0, 2), (1, 2)]
            for pi, p in enumerate(picks):
                nums = frozenset(n for n in range(1, 37) if Rueda.opcion_de(k, n) in p)
                out[I.grupo].append(Candidata(k, p, nums, len(nums) / 37, ci, pi))
        self.cands = out

    def reiniciar(self) -> None:
        """Sesión nueva: todo en cero."""
        self.lv = {"A": 1, "B": 1}                       # nivel de la escalera de cada pata
        self.sig: Optional[Senal] = None
        self.sq = 0
        self.arm = -1                                    # sq de la señal apostada
        self.sucio = True                                # hay que analizar tras el último giro
        self.sec: Optional[float] = None                 # capital de referencia de la sesión secundaria
        self.sec_n = 0
        self.st = {"A": {"w": 0, "l": 0, "cap": 0}, "B": {"w": 0, "l": 0, "cap": 0}}
        self.res = 0
        self.ultimo: Optional[ResultadoGiro] = None

    def limpiar_historial(self) -> None:
        """Borra solo la señal en curso: niveles, sesión secundaria y totales se conservan."""
        self.sig = None
        self.arm = -1
        self.sucio = True

    def necesita_analisis(self) -> bool:
        return self.sig is None and self.sucio

    # ---- un giro ----
    def giro(self, n: int) -> List[ResultadoApuesta]:
        """Resuelve las apuestas REALES (armadas) con el número n y descarta la señal."""
        ev: List[ResultadoApuesta] = []
        s = self.sig
        self.sucio = True
        if s is not None and self.arm == s.sq:
            for L in s.patas:
                g = PATA[CATEGORIAS[L.cat].grupo]
                gana = 1 <= n <= 36 and n in L.nums
                u, nb = L.ua, L.nb
                monto = u * self.cu * nb
                retorno = (2 if nb == 1 else 3) * u * self.cu if gana else 0.0
                S = self.st[g]
                if gana:
                    S["w"] += 1
                    self.lv[g] = max(1, self.lv[g] - 1)
                else:
                    S["l"] += 1
                    self.lv[g] += 1
                    if self.lv[g] > self.max:
                        S["cap"] += 1
                        self.lv[g] = 1
                ev.append(ResultadoApuesta(L.cat, g, gana, u, monto, retorno))
            w = sum(1 for e in ev if e.gana)
            neto = sum(e.retorno - e.monto for e in ev)
            self.res += 1
            self.ultimo = ResultadoGiro(self.res, w, len(ev) - w, _r2(neto))
        self.sig = None
        self.arm = -1
        return ev

    def liquidar(self, cap: float) -> bool:
        """Sesión secundaria: si el capital SUPERA la referencia, niveles a 1 y la referencia pasa a ser el capital actual."""
        if self.sec is None or not math.isfinite(cap):
            return False
        if _c(cap) > _c(self.sec):
            self.lv = {"A": 1, "B": 1}
            self.sec = cap
            self.sec_n += 1
            return True
        return False

    # ---- análisis ----
    def analizar(self, ctx: Optional[ContextoCpz]) -> Optional[Senal]:
        if ctx is None or not ctx.algs or not ctx.zonas:
            return None
        wt, ls = ctx.wt, ctx.ls
        Z: Set[int] = set()
        for z in ctx.zonas:
            Z.update(z.numeros)
        need = {1: bool(self.cands[1]), 2: bool(self.cands[2])}
        if not need[1] and not need[2]:
            return None
        best: Optional[Senal] = None

        for al in ctx.algs:
            B = [n for n in al.numeros if n in Z]
            if len(B) < self.minb:
                continue
            patas: List[Pata] = []
            ok = True
            for g in (1, 2):
                if not ok:
                    break
                if not need[g]:
                    continue
                bl: Optional[Pata] = None
                for cd in self.cands[g]:
                    hit = sum(1 for n in B if n in cd.nums)
                    cov = hit / len(B)
                    if not cov > cd.base + 1e-12:
                        continue
                    I = CATEGORIAS[cd.cat]
                    tot = sum(wt.get(f"{cd.cat}:{o}", 0.0) for o in I.opciones)
                    mine = 0.0
                    rec = 0
                    for oi in cd.opts:
                        key = f"{cd.cat}:{I.opciones[oi]}"
                        mine += wt.get(key, 0.0)
                        rec += ls.get(key, -1)
                    tr = mine / tot if tot > 0 else len(cd.opts) / len(I.opciones)
                    pr = (cov + tr) / 2
                    cand = Pata(cd.cat, cd.opts, cd.nums, pr, cov, tr, rec, cd.ci, cd.pi)
                    if bl is None or self._mejor_pata(cand, bl):
                        bl = cand
                if bl is None:
                    ok = False
                else:
                    patas.append(bl)
            if not ok or not patas:
                continue
            sc = sum(p.pr for p in patas) / len(patas)
            mejor = (best is None or sc > best.pr + 1e-12 or
                     (abs(sc - best.pr) <= 1e-12 and (al.k > best.racha or (al.k == best.racha and int(al.a) < int(best.alg)))))
            if mejor:
                best = Senal(str(al.a), al.k, sc, len(B), patas)
        if best is None:
            return None
        best.zonas = [z.nombre for z in ctx.zonas]
        for p in best.patas:
            p.nb = 1 if CATEGORIAS[p.cat].grupo == 1 else 2
        return best

    @staticmethod
    def _mejor_pata(c: Pata, b: Pata) -> bool:
        if c.pr > b.pr + 1e-12:
            return True
        if abs(c.pr - b.pr) > 1e-12:
            return False
        if c.tr > b.tr + 1e-12:
            return True
        if abs(c.tr - b.tr) > 1e-12:
            return False
        if c.rec != b.rec:
            return c.rec > b.rec
        return c.ci < b.ci or (c.ci == b.ci and c.pi < b.pi)

    def detectar(self, ok: bool, ctx: Optional[ContextoCpz]) -> bool:
        """Detecta la señal del próximo giro (solo si ok: ya pasó la espera y no hay meta/stop)."""
        if not ok or not self.necesita_analisis():
            return False
        self.sucio = False
        s = self.analizar(ctx)
        if s is None:
            return False
        self.sq += 1
        s.sq = self.sq
        self.sig = s
        return True

    # ---- apuestas ----
    def armar(self, cap: float) -> int:
        """Marca como apostada la señal actual (congela el nivel de cada pata). Si aún no hay sesión secundaria
        guarda el capital de este momento. Devuelve cuántas patas se apuestan."""
        s = self.sig
        if s is None:
            return 0
        if self.arm != s.sq:
            self.arm = s.sq
            for L in s.patas:
                L.ua = self.lv[PATA[CATEGORIAS[L.cat].grupo]]
            if self.sec is None and math.isfinite(cap):
                self.sec = cap
        return len(s.patas)

    def desarmar(self) -> None:
        if self.sig is not None and self.arm == self.sig.sq:
            self.arm = -1

    def apuestas(self) -> List[Apuesta]:
        s = self.sig
        if s is None:
            return []
        armada = self.arm == s.sq
        out: List[Apuesta] = []
        for L in s.patas:
            I = CATEGORIAS[L.cat]
            g = PATA[I.grupo]
            u = L.ua if armada and L.ua else self.lv[g]
            out.append(Apuesta(L.cat, I.nombre, L.etiqueta, g, u, L.nb, u * self.cu * L.nb,
                               math.floor(L.pr * 1000 + 0.5) / 1000, s.sq, armada))
        return out

    def niveles(self) -> Dict[str, int]:
        return {"a": self.lv["A"], "b": self.lv["B"]}


# ----------------------------------------------------------------------------------------------------------
# Dinero
# ----------------------------------------------------------------------------------------------------------
class Capital:
    """K() de index.html: capital = inicial + neto de las filas (cada fila a 2 decimales)."""

    def __init__(self, inicial: float):
        self.inicial = float(inicial)
        self._neto_c = 0

    def aplicar(self, apostado: float, cobrado: float) -> None:
        self._neto_c += _c(cobrado) - _c(apostado)

    @property
    def neto(self) -> float:
        return self._neto_c / 100

    @property
    def total(self) -> float:
        return self.neto + self.inicial

    @property
    def pct(self) -> float:
        ini = self.inicial
        return (self.total / (ini if ini > 0 else 1) - (1 if ini > 0 else 0)) * 100


class SesionPrincipal:
    """STP() de index.html: meta % (def. 5) y stop-loss % (0 = sin stop-loss)."""

    def __init__(self, meta_pct: float = 5.0, sl_pct: float = 0.0):
        self.meta = float(meta_pct) or 5.0
        self.sl = float(sl_pct or 0.0)

    def estado(self, cap: Capital) -> str:
        if cap.inicial <= 0:
            return ""
        p = cap.pct
        if p >= self.meta - EPS:
            return "meta"
        if self.sl > 0 and p <= -self.sl + EPS:
            return "loss"
        return ""



# ----------------------------------------------------------------------------------------------------------
# Conexión: un WebSocket de Pragmatic por mesa (wsOn() de index.html)
# ----------------------------------------------------------------------------------------------------------
CABECERAS_WS: Dict[str, str] = {
    "User-Agent": "Mozilla/5.0 (Linux; Android 13) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Mobile Safari/537.36",
}
if os.getenv("WS_ORIGIN"):
    CABECERAS_WS["Origin"] = os.getenv("WS_ORIGIN", "")


class AlimentadorMesa:
    """Al conectar manda `subscribe` con key=[mesa]; el servidor responde con las últimas 20 rondas
    (`last20Results`, la más nueva primero) y después un mensaje por giro (`gameId` + `result`).
    Reintenta para siempre y reconecta si pasan RECV_TIMEOUT segundos sin mensajes."""

    def __init__(self, clave: int, al_historial: Callable[[List[int]], None], al_giro: Callable[[int], None],
                 al_estado: Optional[Callable[[str], None]] = None, *, sesion: aiohttp.ClientSession,
                 url: str = WS_URL, casino_id: str = CASINO_ID, moneda: str = MONEDA, espera_reintento: float = 5.0,
                 cabeceras: Optional[Dict[str, str]] = None):
        self.clave = int(clave)
        self.al_historial = al_historial
        self.al_giro = al_giro
        self.al_estado = al_estado or (lambda t: None)
        self.url, self.casino_id, self.moneda = url, casino_id, moneda
        self.espera_reintento = espera_reintento
        self.cabeceras = cabeceras
        self._sesion = sesion
        self._cargado = False
        self._vistos: "OrderedDict[str, None]" = OrderedDict()
        self._ws = None
        self._parar = asyncio.Event()
        self.conectado = False

    @staticmethod
    def _a_numero(v) -> Optional[int]:
        try:
            n = int(str(v).strip())
        except (TypeError, ValueError):
            return None
        return n if 0 <= n <= 36 else None

    def _ver(self, game_id) -> bool:
        """True si es la primera vez que se ve este gameId."""
        if not game_id:
            return False
        if game_id in self._vistos:
            return False
        self._vistos[game_id] = None
        while len(self._vistos) > 5000:
            self._vistos.popitem(last=False)
        return True

    def _tomar(self, game_id, resultado) -> None:
        if not self._ver(game_id):
            return
        n = self._a_numero(resultado)
        if n is not None:
            self.al_giro(n)

    def procesar(self, texto: str) -> None:
        try:
            d = json.loads(texto)
        except ValueError:
            return
        if not isinstance(d, dict):
            return
        ls = d.get("last20Results")
        ls = ls if isinstance(ls, list) else []
        if ls:
            if not self._cargado:
                self._cargado = True
                for r in ls:
                    if isinstance(r, dict):
                        self._ver(r.get("gameId"))
                h20 = [n for n in (self._a_numero(r.get("result")) for r in reversed(ls[:20]) if isinstance(r, dict))
                       if n is not None]
                self.al_historial(h20)
            else:
                # reconexión: procesa las rondas que pasaron mientras estuvo caído (los gameId ya vistos se saltan)
                for r in reversed(ls):
                    if isinstance(r, dict):
                        self._tomar(r.get("gameId"), r.get("result"))
        if d.get("gameId") and d.get("result") is not None:
            self._tomar(d.get("gameId"), d.get("result"))

    async def correr(self) -> None:
        reintentos = 0
        cierre = (aiohttp.WSMsgType.CLOSE, aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.CLOSING, aiohttp.WSMsgType.ERROR)
        while not self._parar.is_set():
            self.al_estado("Conectando…")
            try:
                async with self._sesion.ws_connect(self.url, heartbeat=30, headers=self.cabeceras) as ws:
                    self._ws = ws
                    reintentos = 0
                    self.conectado = True
                    self.al_estado("Conectada")
                    await ws.send_json({"type": "subscribe", "casinoId": self.casino_id,
                                        "currency": self.moneda, "key": [self.clave]})
                    while True:
                        msg = await ws.receive(timeout=RECV_TIMEOUT)
                        if msg.type == aiohttp.WSMsgType.TEXT:
                            self.procesar(msg.data)
                        elif msg.type == aiohttp.WSMsgType.BINARY:
                            try:
                                self.procesar(msg.data.decode("utf-8"))
                            except UnicodeDecodeError:
                                pass
                        elif msg.type in cierre:
                            break
            except asyncio.CancelledError:
                raise
            except asyncio.TimeoutError:
                log.warning("mesa %s: sin mensajes o sin respuesta, reconectando", self.clave)
            except (aiohttp.ClientError, OSError) as e:
                log.warning("mesa %s: %s", self.clave, e)
            except Exception:                                    # nunca dejar morir la tarea de la mesa
                log.exception("mesa %s: error inesperado", self.clave)
            finally:
                self._ws = None
                self.conectado = False
            if self._parar.is_set():
                break
            reintentos += 1
            espera = min(60.0, self.espera_reintento * reintentos)
            self.al_estado(f"Desconectada · reintento en {espera:.0f} s")
            try:
                await asyncio.wait_for(self._parar.wait(), timeout=espera)
            except asyncio.TimeoutError:
                pass

    async def detener(self) -> None:
        self._parar.set()
        if self._ws is not None and not self._ws.closed:
            await self._ws.close()


class FeedMesa:
    """Una mesa compartida por todos los chats: historial (hasta HIST_MAX) + suscriptores de cada giro."""

    def __init__(self, clave: int, http: aiohttp.ClientSession):
        self.clave = clave
        self.nombre = MESAS[clave]
        self.hist: Deque[int] = deque(maxlen=HIST_MAX)
        self.subs: Dict[int, Callable[[int], None]] = {}
        self.estado = "Sin conectar"
        self.ultimo_ts = 0.0
        self.alimentador = AlimentadorMesa(clave, self._historial, self._giro, self._estado,
                                           sesion=http, cabeceras=CABECERAS_WS)

    @property
    def conectado(self) -> bool:
        return self.alimentador.conectado

    @property
    def ultimo(self) -> Optional[int]:
        return self.hist[-1] if self.hist else None

    def _historial(self, nums: List[int]) -> None:
        self.hist.clear()
        self.hist.extend(nums)
        log.info("mesa %s: cargadas las últimas %d rondas", self.clave, len(nums))

    def _giro(self, n: int) -> None:
        self.hist.append(n)
        self.ultimo_ts = time.time()
        for clave, cb in list(self.subs.items()):
            try:
                cb(n)
            except Exception:
                log.exception("mesa %s: error procesando el giro para el chat %s", self.clave, clave)

    def _estado(self, texto: str) -> None:
        if texto != self.estado:
            log.info("mesa %s: %s", self.clave, texto)
        self.estado = texto

    def suscribir(self, clave: int, cb: Callable[[int], None]) -> None:
        self.subs[clave] = cb

    def desuscribir(self, clave: int) -> None:
        self.subs.pop(clave, None)


# ----------------------------------------------------------------------------------------------------------
# Formatos de los mensajes
# ----------------------------------------------------------------------------------------------------------
BANDERAS = {221: "🇷🇺", 222: "🇩🇪", 223: "🇮🇹", 224: "🇹🇷"}


def emoji_numero(n: int) -> str:
    return "🟢" if n == 0 else ("🔴" if n in Rueda.ROJOS else "⚫")


def dinero(v: float) -> str:
    """$500 · $1500 · $2.50 (sin decimales cuando el monto es entero)."""
    c = _c(v)
    s = "-" if c < 0 else ""
    c = abs(c)
    return f"{s}${c // 100}" if c % 100 == 0 else f"{s}${c // 100}.{c % 100:02d}"


def dinero2(v: float) -> str:
    """$X.XX (siempre con 2 decimales, sin signo)."""
    c = abs(_c(v))
    return f"${c // 100}.{c % 100:02d}"


def num(v: float) -> str:
    """5 · 5.7 · 12.5 (sin ceros de más)."""
    return f"{v:.2f}".rstrip("0").rstrip(".")


def mesa_txt(clave: int) -> str:
    return f"{BANDERAS.get(clave, '🎰')} {MESAS.get(clave, f'Mesa {clave}')}"


def _opciones(p: Pata) -> str:
    return " y ".join(CATEGORIAS[p.cat].etiquetas[o] for o in p.opts)


def lineas_entrada(p: Pata, a: Apuesta) -> List[str]:
    if p.cat == "doc":
        return [f"🏁 ENTRADA DOCENAS: {_opciones(p)}",
                f"🟢 UNIDAD {a.nivel} u.: {dinero(a.monto / a.botones)} por docena"]
    if p.cat == "cl":
        return [f"🏁 ENTRADA COLUMNAS: {_opciones(p)}",
                f"🟢 UNIDAD {a.nivel} u.: {dinero(a.monto / a.botones)} por columna"]
    if p.cat == "col":
        color = "Rojo 🔴" if p.opts[0] == 0 else "Negro ⚫"
        return [f"🏁 ENTRADA A COLOR: {color}", f"⚪ UNIDAD {a.nivel} u.: {dinero(a.monto)}"]
    rango = "Bajos (1-18)" if p.opts[0] == 0 else "Altos (19-36)"
    return [f"🏁 ENTRADA NÚMEROS: {rango}", f"⚪ UNIDAD {a.nivel} u.: {dinero(a.monto)}"]


def etiqueta_resultado(p: Pata) -> str:
    if p.cat == "doc":
        return f"Docenas {_opciones(p)}"
    if p.cat == "cl":
        return f"Columnas {_opciones(p)}"
    if p.cat == "col":
        return "Color Rojo 🔴" if p.opts[0] == 0 else "Color Negro ⚫"
    return "Números Bajos" if p.opts[0] == 0 else "Números Altos"


def texto_senal(clave_mesa: int, ultimo: int, senal: Senal, apuestas: List[Apuesta], intento: int) -> str:
    lineas: List[str] = []
    if intento > 1:
        lineas.append(f"🔁 INTENTO {intento} de {INTENTOS}")
    lineas.append(f"🏦 RULETA: {MESAS.get(clave_mesa, clave_mesa)}")
    lineas.append(f"👉🏽 INGRESAR DESPUES: {ultimo} {emoji_numero(ultimo)}")
    # primero la entrada 2:1 (docenas/columnas) y después la 1:1 (color/números), como en los ejemplos
    pares = sorted(zip(senal.patas, apuestas), key=lambda pa: -CATEGORIAS[pa[0].cat].grupo)
    for p, a in pares:
        lineas.append("")
        lineas.extend(lineas_entrada(p, a))
    return "\n".join(lineas)


def texto_gano(ganadoras: List[str], intento: int, n: int) -> str:
    return ("🍀🍀🍀 ¡GANAMOS! 🍀🍀🍀\n"
            f"✅ Resultado: {' + '.join(ganadoras)}\n"
            f"⬜ Intentos Realizados: {intento} | {n}")


def texto_perdio(intento: int, n: int) -> str:
    return ("💮💮💮 ¡PERDIMOS! 💮💮💮\n"
            f"♦️ Resultado: Número {n} {emoji_numero(n)}\n"
            f"⬜ Intentos Realizados: {intento} | {n}")


def texto_meta(nro: int, cap: Capital) -> str:
    return (f"🏆 ¡META CUMPLIDA! {nro} 🏆\n"
            f"🔻 Capital Inicial: {dinero2(cap.inicial)}\n"
            f"🔻 Ganancias: +{dinero2(cap.neto)}\n"
            f"🔻 Aumento de Capital: {cap.pct:.2f}%")


def texto_sin_capital(cap: Capital, proxima: float) -> str:
    return ("💸 ¡CAPITAL INSUFICIENTE! 💸\n"
            f"🔻 Capital Inicial: {dinero2(cap.inicial)}\n"
            f"🔻 Capital Actual: {dinero2(cap.total)}\n"
            f"🔻 Próxima apuesta: {dinero2(proxima)}\n"
            f"🔻 Resultado: {cap.pct:+.2f}%")


def texto_stop_loss(cap: Capital) -> str:
    return ("🛑 ¡STOP LOSS ALCANZADO! 🛑\n"
            f"🔻 Capital Inicial: {dinero2(cap.inicial)}\n"
            f"🔻 Pérdidas: -{dinero2(cap.neto)}\n"
            f"🔻 Disminución de Capital: {cap.pct:.2f}%")


# ----------------------------------------------------------------------------------------------------------
# Sesión de un chat sobre una mesa
# ----------------------------------------------------------------------------------------------------------
@dataclass
class ConfigSesion:
    mesa: int
    capital: float
    meta: float                     # % de ganancia
    sl: float                       # % de pérdida (0 = sin stop loss)
    unidad: float


class SesionCpz:
    """Motor CPZ + capital + meta/stop-loss + intentos de UNA sesión de un chat (puerto de MesaCpz)."""

    def __init__(self, chat: "Chat", cfg: ConfigSesion, feed: FeedMesa, bot: "BotTelegram"):
        self.chat, self.cfg, self.feed, self.bot = chat, cfg, feed, bot
        self.motor = MotorCpz(ConfigCpz(max_nivel=MAX_NIVEL, unidad=cfg.unidad))
        self.constructor = ConstructorContexto(self.motor.cfg)
        self.capital = Capital(cfg.capital)
        self.principal = SesionPrincipal(cfg.meta, cfg.sl)
        self.espera = ESPERA_GIROS
        self.intento = 0                            # 0 = sin señal · 1..INTENTOS = intento de la señal en curso
        self.activa = False
        self.ganadas: List[int] = [0] * (INTENTOS + 1)   # ganadas[i] = señales ganadas en el intento i
        self.perdidas = 0
        self.giros = 0

    # -- ciclo de vida --
    def iniciar(self) -> None:
        self.activa = True
        self.feed.suscribir(self.chat.id, self.nuevo_giro)
        self._detectar()

    def detener(self) -> None:
        self.activa = False
        self.feed.desuscribir(self.chat.id)
        self.motor.limpiar_historial()
        self.intento = 0

    # -- un giro de la mesa --
    def nuevo_giro(self, n: int) -> None:
        if not self.activa:
            return
        self.giros += 1
        if self.espera > 0:
            self.espera -= 1
        s = self.motor.sig
        eventos = self.motor.giro(n)
        if eventos and s is not None:
            apostado = sum(e.monto for e in eventos)
            cobrado = sum(e.retorno for e in eventos)
            self.capital.aplicar(apostado, cobrado)
            self.motor.liquidar(self.capital.total)
            motivo = self._motivo()
            if _c(cobrado) > _c(apostado):                                  # ganancia neta en el giro
                ganadoras = [etiqueta_resultado(p) for p, e in
                             sorted(zip(s.patas, eventos), key=lambda pe: -CATEGORIAS[pe[0].cat].grupo) if e.gana]
                self.ganadas[self.intento] += 1
                self.bot.enviar(self.chat.id, texto_gano(ganadoras, self.intento, n))
                self.intento = 0
            elif self.intento < INTENTOS and not motivo:                    # falló: se repite la entrada
                self.intento += 1
                self._rearmar(s)
                self.bot.enviar(self.chat.id, self._texto_senal())
            else:                                                           # falló el último intento
                self.perdidas += 1
                self.bot.enviar(self.chat.id, texto_perdio(self.intento, n))
                self.intento = 0
            if motivo:
                self.bot.terminar(self.chat, motivo)
                return
        self._detectar()

    def _rearmar(self, s: Senal) -> None:
        """Vuelve a poner la MISMA señal para el intento siguiente, con los niveles actuales de la escalera."""
        m = self.motor
        m.sq += 1
        s.sq = m.sq
        m.sig = s
        m.sucio = False
        m.armar(self.capital.total)

    def proxima_apuesta(self) -> float:
        """Lo que cuesta la próxima señal con los niveles actuales: 1:1 (1 ficha) + 2:1 (2 fichas)."""
        nv = self.motor.niveles()
        return (nv["a"] + 2 * nv["b"]) * self.cfg.unidad

    def _motivo(self) -> str:
        """meta · loss (SesionPrincipal) · capital (no alcanza para la próxima apuesta) · '' (seguir)."""
        m = self.principal.estado(self.capital)
        if not m and _c(self.capital.total) < _c(self.proxima_apuesta()):
            m = "capital"
        return m

    def _detectar(self) -> None:
        if not self.activa or self.espera > 0 or not self.motor.necesita_analisis():
            return
        motivo = self._motivo()
        if motivo:
            self.bot.terminar(self.chat, motivo)
            return
        ctx = self.constructor.construir(list(self.feed.hist))
        if self.motor.detectar(True, ctx):
            self.motor.armar(self.capital.total)
            self.intento = 1
            self.bot.enviar(self.chat.id, self._texto_senal())

    def _texto_senal(self) -> str:
        s = self.motor.sig
        ultimo = self.feed.ultimo
        return texto_senal(self.cfg.mesa, ultimo if ultimo is not None else 0, s, self.motor.apuestas(), self.intento)

    @property
    def total_ganadas(self) -> int:
        return sum(self.ganadas)




# ─── BOT + FLASK ───────────────────────────────────────────────────────────────
bot = AsyncTeleBot(BOT_TOKEN, parse_mode='HTML')
_main_loop: Optional[asyncio.AbstractEventLoop] = None
flask_app = Flask(__name__)
feeds: Dict[int, "FeedMesa"] = {}
cpz: Optional["BotCpz"] = None
acceso: Optional["ControlAcceso"] = None
INICIO = time.time()


# ─── TELEGRAM HELPERS ──────────────────────────────────────────────────────────
def tg_codigo(e: Exception) -> int:
    """error_code de Telegram (0 si no es un error de la API: red, timeout…)."""
    try:
        return int(getattr(e, "error_code", 0) or 0)
    except (TypeError, ValueError):
        return 0


async def tg(fn: Callable, *args, **kwargs) -> Any:
    """Llama a un método del bot: respeta el 429 (retry_after) y reintenta una vez si falla la red."""
    for intento in range(4):
        try:
            return await fn(*args, **kwargs)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            codigo = tg_codigo(e)
            if codigo == 429:
                rj = getattr(e, "result_json", None) or {}
                espera = (rj.get("parameters") or {}).get("retry_after", 3) if isinstance(rj, dict) else 3
                await asyncio.sleep(float(espera) + 0.5)
                continue
            if codigo == 0 and intento == 0:
                await asyncio.sleep(1.5)
                continue
            raise
    raise RuntimeError("Telegram no respondió")


async def send_msg(chat_id: int, text: str, reply_markup=None) -> Optional[int]:
    msg = await tg(bot.send_message, chat_id=chat_id, text=text, parse_mode="HTML", reply_markup=reply_markup)
    return getattr(msg, "message_id", None)


async def edit_msg(chat_id: int, msg_id: int, text: str, reply_markup=None) -> bool:
    """Edita un mensaje. 'message is not modified' cuenta como éxito; otro error devuelve False."""
    try:
        await tg(bot.edit_message_text, text, chat_id=chat_id, message_id=msg_id, parse_mode="HTML",
                 reply_markup=reply_markup)
        return True
    except Exception as e:
        if "not modified" in str(e).lower():
            return True
        logger.debug(f"No se pudo editar el mensaje {msg_id} del chat {chat_id}: {e}")
        return False


class Mensajero:
    """Una cola por chat: los mensajes de cada chat salen en orden (resultado -> señal siguiente)."""

    def __init__(self, al_bloqueo: Callable[[int], None]):
        self.al_bloqueo = al_bloqueo
        self.colas: Dict[int, asyncio.Queue] = {}
        self.tareas: Dict[int, asyncio.Task] = {}

    def enviar(self, chat_id: int, texto: str, kb=None, al_enviar: Optional[Callable[[int], None]] = None) -> None:
        q = self.colas.get(chat_id)
        if q is None:
            q = self.colas[chat_id] = asyncio.Queue()
            self.tareas[chat_id] = asyncio.create_task(self._trabajar(chat_id, q), name=f"tg-{chat_id}")
        q.put_nowait((texto, kb, al_enviar))

    async def _trabajar(self, chat_id: int, q: asyncio.Queue) -> None:
        while True:
            texto, kb, al_enviar = await q.get()
            try:
                mid = await send_msg(chat_id, texto, kb)
                if al_enviar and mid:
                    al_enviar(mid)
            except asyncio.CancelledError:
                raise
            except Exception as e:
                logger.warning(f"[{BOT_VERSION}] ❌ NO SE PUDO ENVIAR al chat {chat_id}: {e}")
                if tg_codigo(e) == 403:                   # el usuario bloqueó el bot
                    self.al_bloqueo(chat_id)

    async def cerrar(self) -> None:
        for t in self.tareas.values():
            t.cancel()
        await asyncio.gather(*self.tareas.values(), return_exceptions=True)


def teclado(filas: List[List[Tuple[str, str]]]) -> types.InlineKeyboardMarkup:
    kb = types.InlineKeyboardMarkup()
    for fila in filas:
        kb.row(*[types.InlineKeyboardButton(t, callback_data=d) for t, d in fila])
    return kb


PASOS: Tuple[str, ...] = ("mesa", "capital", "meta", "sl", "unidad")
CAMPO_DE_ACCION = {"mesa": "mesa", "cap": "capital", "meta": "meta", "sl": "sl", "uni": "unidad"}


def leer_numero(texto: str, decimal: bool = False) -> Optional[float]:
    """'50000', '50.000', '50,000', '$1.500,50', '5.7', '5,7%', '50k'. Con decimal=True un único separador
    siempre es decimal (para porcentajes)."""
    s = texto.strip().lower()
    for q in ("$", "%", " ", "usd", "cop", "ars", "u."):
        s = s.replace(q, "")
    mult = 1.0
    if s.endswith("k"):
        mult, s = 1000.0, s[:-1]
    if not s or not re.fullmatch(r"[\d.,]+", s):
        return None
    if "." in s and "," in s:
        dec = "." if s.rfind(".") > s.rfind(",") else ","
        s = s.replace("," if dec == "." else ".", "").replace(dec, ".")
    elif "." in s or "," in s:
        sep = "." if "." in s else ","
        partes = s.split(sep)
        miles = len(partes) > 2 or (not decimal and len(partes[1]) == 3 and partes[0] not in ("", "0"))
        s = s.replace(sep, "") if miles else s.replace(sep, ".")
    try:
        v = float(s) * mult
    except ValueError:
        return None
    return v if math.isfinite(v) else None


@dataclass
class Chat:
    id: int
    paso: str = ""                  # "" · mesa · capital · meta · sl · unidad · resumen · modificar
    editando: bool = False          # modificando un solo dato desde el resumen
    borrador: Dict[str, float] = field(default_factory=dict)
    error: str = ""
    ultima: Optional[ConfigSesion] = None
    sesion: Optional[SesionCpz] = None
    panel_id: Optional[int] = None  # la burbuja con botones que se va editando
    metas: int = 0                  # metas cumplidas en este chat




class BotCpz:
    """Estado de cada chat (asistente, sesión, burbuja del menú) y las respuestas a botones y mensajes."""

    def __init__(self, feeds: Dict[int, FeedMesa]):
        self.feeds = feeds
        self.chats: Dict[int, Chat] = {}
        self.mensajero = Mensajero(self._bloqueado)
        self._tareas: Set[asyncio.Task] = set()

    # ---------------- utilidades ----------------
    def _chat(self, chat_id: int) -> Chat:
        c = self.chats.get(chat_id)
        if c is None:
            c = self.chats[chat_id] = Chat(chat_id)
        return c

    def _tarea(self, coro) -> None:
        t = asyncio.create_task(coro)
        self._tareas.add(t)
        t.add_done_callback(self._tareas.discard)

    def enviar(self, chat_id: int, texto: str, kb=None, al_enviar: Optional[Callable[[int], None]] = None) -> None:
        self.mensajero.enviar(chat_id, texto, kb, al_enviar)

    async def _panel(self, chat: Chat, texto: str, kb=None, nuevo: bool = False) -> None:
        """Edita la burbuja del menú; si no se puede (o nuevo=True) manda una burbuja nueva."""
        if chat.panel_id and not nuevo and await edit_msg(chat.id, chat.panel_id, texto, kb):
            return
        try:
            chat.panel_id = await send_msg(chat.id, texto, kb)
        except Exception as e:
            logger.warning(f"chat {chat.id}: no se pudo mostrar el menú ({e})")
            if tg_codigo(e) == 403:
                self._bloqueado(chat.id)

    async def _editar_silencioso(self, chat_id: int, message_id: int, texto: str) -> None:
        await edit_msg(chat_id, message_id, texto)

    def _bloqueado(self, chat_id: int) -> None:
        chat = self.chats.get(chat_id)
        if chat is not None and chat.sesion is not None:
            self.terminar(chat, "bloqueo")

    # ---------------- vistas (texto + botones) ----------------
    def v_inicio(self, chat: Chat) -> Tuple[str, Any]:
        txt = ("🐧 <b>CPZ RULETAS</b>\n"
               "Señales de la estrategia CPZ para las ruletas en vivo de Pragmatic Play.\n\n"
               "🎯 Cada señal trae una entrada <b>2:1</b> (docenas o columnas) y una <b>1:1</b> "
               f"(color o bajos/altos), con escalera de unidades y hasta {INTENTOS} intentos.\n\n"
               "Tocá el botón para armar tu sesión 👇")
        return txt, teclado([[("▶️ INICIAR SESIÓN", "ini")]])

    def _cabecera(self, b: Dict[str, float]) -> str:
        partes = []
        if "mesa" in b:
            partes.append(mesa_txt(int(b["mesa"])))
        if "capital" in b:
            partes.append(f"💰 {dinero(b['capital'])}")
        if "meta" in b:
            partes.append(f"🎯 {num(b['meta'])}%")
        if "sl" in b:
            partes.append("🛑 sin SL" if b["sl"] == 0 else f"🛑 {num(b['sl'])}%")
        if "unidad" in b:
            partes.append(f"🪙 {dinero(b['unidad'])}")
        return " · ".join(partes)

    def _pie(self, chat: Chat, filas: List[List[Tuple[str, str]]], clave: str, accion: str,
             formato: Callable[[float], str]) -> List[List[Tuple[str, str]]]:
        """Botón «Mantener» (si el dato ya estaba) + Atrás / Cancelar."""
        if clave in chat.borrador:
            v = chat.borrador[clave]
            filas = filas + [[(f"✔️ Mantener {formato(v)}", f"{accion}:{v}")]]
        return filas + [[("⬅️ Atrás", "atras"), ("❌ Cancelar", "cancel")]]

    def v_paso(self, chat: Chat) -> Tuple[str, Any]:
        b, paso = chat.borrador, chat.paso
        err = f"\n\n⚠️ <i>{html.escape(chat.error)}</i>" if chat.error else ""
        chat.error = ""
        cab = self._cabecera(b)
        cab = f"{cab}\n\n" if cab else ""
        if paso == "mesa":
            filas = []
            for c, f in self.feeds.items():
                u = f.ultimo
                estado = f" · último {u} {emoji_numero(u)}" if u is not None else " · conectando…"
                filas.append([(f"{mesa_txt(c)}{estado}", f"mesa:{c}")])
            filas.append([("❌ Cancelar", "cancel")])
            return f"🎰 <b>PASO 1 de 5 · RULETA</b>\n{cab}Elegí la mesa que vamos a analizar:{err}", teclado(filas)
        if paso == "capital":
            txt = (f"💰 <b>PASO 2 de 5 · CAPITAL INICIAL</b>\n{cab}"
                   "✍️ Escribí tu capital inicial (solo el número).\nEjemplo: <code>50000</code>" + err)
            return txt, teclado(self._pie(chat, [], "capital", "cap", dinero))
        if paso == "meta":
            cap = b.get("capital", 0.0)
            ops = [3, 5, 5.7, 10]
            filas = [[(f"{num(m)}% · +{dinero(cap * m / 100)}", f"meta:{m}") for m in ops[i:i + 2]] for i in (0, 2)]
            txt = (f"🎯 <b>PASO 3 de 5 · META</b>\n{cab}"
                   "¿Qué porcentaje de ganancia querés alcanzar? Al cumplirlo la sesión se detiene sola.\n"
                   "Tocá una opción o escribí otro % (ej: <code>7.5</code>)" + err)
            return txt, teclado(self._pie(chat, filas, "meta", "meta", lambda v: f"{num(v)}%"))
        if paso == "sl":
            cap = b.get("capital", 0.0)
            ops = [10, 20, 30, 50]
            filas = [[("🚫 Sin stop loss", "sl:0")]]
            filas += [[(f"{num(s)}% · -{dinero(cap * s / 100)}", f"sl:{s}") for s in ops[i:i + 2]] for i in (0, 2)]
            txt = (f"🛑 <b>PASO 4 de 5 · STOP LOSS</b>\n{cab}"
                   "¿Cuánto % del capital aceptás perder como máximo? Al llegar ahí la sesión se detiene.\n"
                   "Tocá una opción o escribí otro % (<code>0</code> = sin stop loss)" + err)
            return txt, teclado(self._pie(chat, filas, "sl", "sl", lambda v: "sin SL" if v == 0 else f"{num(v)}%"))
        if paso == "unidad":
            cap = b.get("capital", 0.0)
            sug = []
            for pct in (1.0, 0.5):
                u = _r2(cap * pct / 100)
                if u > 0 and all(abs(u - x) > 1e-9 for x, _ in sug):
                    sug.append((u, pct))
            filas = [[(f"{dinero(u)} ({num(p)}% del capital)", f"uni:{u}") for u, p in sug]] if sug else []
            txt = (f"🪙 <b>PASO 5 de 5 · UNIDAD</b>\n{cab}"
                   "Monto de 1 unidad de la escalera. En docenas/columnas va 1 unidad POR docena/columna "
                   f"(2 fichas). La escalera sube hasta {MAX_NIVEL} u.\n"
                   "Tocá una sugerencia o escribí el monto (ej: <code>500</code>)" + err)
            return txt, teclado(self._pie(chat, filas, "unidad", "uni", dinero))
        if paso == "resumen":
            return self.v_resumen(chat, err)
        if paso == "modificar":
            return "✏️ <b>¿Qué querés cambiar?</b>", teclado([
                [("🏦 Ruleta", "mod:mesa"), ("💰 Capital", "mod:capital")],
                [("🎯 Meta", "mod:meta"), ("🛑 Stop loss", "mod:sl")],
                [("🪙 Unidad", "mod:unidad"), ("⬅️ Volver", "mod:volver")],
            ])
        return self.v_inicio(chat)

    def v_resumen(self, chat: Chat, err: str = "") -> Tuple[str, Any]:
        b = chat.borrador
        cap, meta, sl, u = b["capital"], b["meta"], b["sl"], b["unidad"]
        maxima = 3 * MAX_NIVEL * u                    # 1:1 al tope + 2 fichas de 2:1 al tope
        sl_txt = "Sin stop loss" if sl == 0 else f"{num(sl)}% → {dinero(cap * (1 - sl / 100))}"
        aviso = " ⚠️ supera tu capital" if maxima > cap else ""
        txt = ("📋 <b>RESUMEN DE TU SESIÓN</b>\n\n"
               f"🏦 Ruleta: {mesa_txt(int(b['mesa']))}\n"
               f"💰 Capital inicial: {dinero(cap)}\n"
               f"🎯 Meta: +{num(meta)}% → {dinero(cap * (1 + meta / 100))}\n"
               f"🛑 Stop loss: {sl_txt}\n"
               f"🪙 Unidad: {dinero(u)}\n"
               f"📶 Escalera: 1 a {MAX_NIVEL} u. por entrada\n"
               f"💸 Apuesta máxima por señal: {dinero(maxima)}{aviso}\n"
               f"🔁 Intentos por señal: {INTENTOS}\n\n"
               "¿Arrancamos?" + err)
        return txt, teclado([[("✅ INICIAR Y ANALIZAR", "go")],
                             [("✏️ Modificar", "mod"), ("❌ Cancelar", "cancel")]])

    def v_activa(self, chat: Chat) -> Tuple[str, Any]:
        s = chat.sesion
        assert s is not None
        cap, cfg, f = s.capital, s.cfg, s.feed
        conexion = "🟢 conectada" if f.conectado else f"🟠 {html.escape(f.estado.lower())}"
        sl_txt = "sin stop loss" if cfg.sl == 0 else dinero(cap.inicial * (1 - cfg.sl / 100))
        nv = s.motor.niveles()
        u = f.ultimo
        ultimo = f"{u} {emoji_numero(u)}" if u is not None else "—"
        detalle = " · ".join(f"{s.ganadas[i]} en intento {i}" for i in range(1, INTENTOS + 1))
        if s.intento:
            estado = f"⏳ Señal en curso · intento {s.intento} de {INTENTOS}"
        elif s.espera:
            estado = f"⏱ Esperando {s.espera} giro(s) en vivo para empezar a analizar…"
        else:
            estado = "🔎 Analizando la mesa… te aviso cuando haya entrada."
        txt = ("🟢 <b>SESIÓN ACTIVA</b>\n"
               f"🏦 {mesa_txt(cfg.mesa)} · {conexion}\n"
               f"💰 Capital: {dinero(cap.total)} ({cap.pct:+.2f}%)\n"
               f"🎯 Meta: {dinero(cap.inicial * (1 + cfg.meta / 100))} · 🛑 Stop loss: {sl_txt}\n"
               f"📶 Niveles: 1:1 → {nv['a']} u. · 2:1 → {nv['b']} u.\n"
               f"🎲 Último número: {ultimo}\n"
               f"📊 Señales: {s.total_ganadas} ✅ ({detalle}) · {s.perdidas} ❌\n\n"
               f"{estado}")
        return txt, teclado([[("🔄 Actualizar", "upd"), ("⏹ Detener", "stop")]])

    def v_confirmar_stop(self) -> Tuple[str, Any]:
        return ("⏹ <b>¿Detener la sesión?</b>\nSe cancela la señal en curso y la sesión se cierra.",
                teclado([[("✅ Sí, detener", "stop_si"), ("↩️ No, seguir", "stop_no")]]))

    def v_nueva(self, chat: Chat) -> Tuple[str, Any]:
        u = chat.ultima
        filas: List[List[Tuple[str, str]]] = []
        txt = "🔁 <b>¿Querés iniciar una nueva sesión?</b>"
        if u is not None:
            sl = "sin SL" if u.sl == 0 else f"{num(u.sl)}%"
            txt += f"\n{mesa_txt(u.mesa)} · 🎯 {num(u.meta)}% · 🛑 {sl} · 🪙 {dinero(u.unidad)}"
            if u.capital > 0 and 3 * u.unidad <= u.capital:
                filas.append([(f"🔁 Sí, nueva sesión con {dinero(u.capital)}", "rep")])
        filas.append([("⚙️ Configurar otra sesión", "cfg")])
        filas.append([("🏁 No, terminar", "fin")])
        return txt, teclado(filas)

    @staticmethod
    def v_finalizada(s: SesionCpz, motivo: str) -> str:
        titulo = {"meta": "🏆 SESIÓN FINALIZADA · META CUMPLIDA", "loss": "🛑 SESIÓN FINALIZADA · STOP LOSS",
                  "capital": "💸 SESIÓN FINALIZADA · CAPITAL INSUFICIENTE"}.get(motivo, "⚪ SESIÓN FINALIZADA")
        return (f"<b>{titulo}</b>\n🏦 {mesa_txt(s.cfg.mesa)}\n"
                f"💰 Capital final: {dinero(s.capital.total)} ({s.capital.pct:+.2f}%)\n"
                f"📊 Señales: {s.total_ganadas} ✅ · {s.perdidas} ❌")

    @staticmethod
    def texto_detenida(s: SesionCpz) -> str:
        cap = s.capital
        signo = "+" if cap.neto >= 0 else "-"
        return ("⏹ SESIÓN DETENIDA\n"
                f"🔻 Capital Inicial: {dinero2(cap.inicial)}\n"
                f"🔻 Capital Final: {dinero2(cap.total)}\n"
                f"🔻 Resultado: {signo}{dinero2(cap.neto)} ({cap.pct:+.2f}%)\n"
                f"📊 Señales: {s.total_ganadas} ✅ · {s.perdidas} ❌")

    # ---------------- sesiones ----------------
    async def _iniciar(self, chat: Chat, cfg: ConfigSesion) -> None:
        ses = SesionCpz(chat, cfg, self.feeds[cfg.mesa], self)
        chat.sesion, chat.ultima = ses, cfg
        chat.paso, chat.editando, chat.borrador = "", False, {}
        await self._panel(chat, *self.v_activa(chat))
        ses.iniciar()
        log.info("chat %s: sesión iniciada en %s (capital %s, meta %s%%, SL %s%%, unidad %s)",
                 chat.id, cfg.mesa, cfg.capital, cfg.meta, cfg.sl, cfg.unidad)

    def terminar(self, chat: Chat, motivo: str) -> None:
        """Cierra la sesión del chat. motivo: meta · loss · manual · bloqueo."""
        ses = chat.sesion
        if ses is None:
            return
        ses.detener()
        chat.sesion = None
        cap = ses.capital
        chat.ultima = ConfigSesion(ses.cfg.mesa, _r2(cap.total), ses.cfg.meta, ses.cfg.sl, ses.cfg.unidad)
        log.info("chat %s: sesión terminada (%s) · capital %.2f (%+.2f%%)", chat.id, motivo, cap.total, cap.pct)
        if motivo == "bloqueo":
            return
        if motivo == "meta":
            chat.metas += 1
            texto = texto_meta(chat.metas, cap)
        elif motivo == "loss":
            texto = texto_stop_loss(cap)
        elif motivo == "capital":
            texto = texto_sin_capital(cap, ses.proxima_apuesta())
        else:
            texto = self.texto_detenida(ses)
        viejo, chat.panel_id = chat.panel_id, None
        if viejo:
            self._tarea(self._editar_silencioso(chat.id, viejo, self.v_finalizada(ses, motivo)))
        self.enviar(chat.id, texto)
        self.enviar(chat.id, *self.v_nueva(chat), al_enviar=lambda mid: setattr(chat, "panel_id", mid))

    async def avisar_reinicio(self) -> None:
        """Render reinicia el servicio (deploy): avisa a las sesiones activas que se detuvieron."""
        envios = []
        for chat in self.chats.values():
            s = chat.sesion
            if s is None:
                continue
            s.detener()
            chat.sesion = None
            txt = ("⚠️ <b>El bot se está reiniciando</b>\n"
                   f"Tu sesión en {mesa_txt(s.cfg.mesa)} se detuvo.\n"
                   f"💰 Capital: {dinero(s.capital.total)} ({s.capital.pct:+.2f}%)\n"
                   "En un minuto tocá /start para armar una nueva sesión.")
            envios.append(asyncio.wait_for(send_msg(chat.id, txt), 8))
        if envios:
            await asyncio.gather(*envios, return_exceptions=True)

    # ---------------- entrada de Telegram ----------------
    async def mensaje(self, message) -> None:
        """Mensaje de texto de telebot (comandos y valores que escribe el usuario)."""
        await self._mensaje(message.chat.id, message.text or "", message.message_id)

    async def callback(self, call) -> None:
        """Botón tocado (callback_query de telebot)."""
        msg = call.message
        await self._callback(call.id, call.data or "", msg.chat.id if msg else None, msg.message_id if msg else None)

    async def _mensaje(self, chat_id: Optional[int], texto: str, message_id: Optional[int]) -> None:
        texto = texto.strip()
        if chat_id is None or not texto:
            return
        chat = self._chat(chat_id)
        if texto.startswith("/"):
            cmd = texto.split()[0].split("@")[0].lower()
            if cmd in ("/start", "/menu", "/inicio"):
                if chat.sesion:
                    await self._panel(chat, *self.v_activa(chat), nuevo=True)
                else:
                    chat.paso, chat.editando, chat.borrador = "", False, {}
                    await self._panel(chat, *self.v_inicio(chat), nuevo=True)
            elif cmd == "/estado":
                if chat.sesion:
                    await self._panel(chat, *self.v_activa(chat), nuevo=True)
                else:
                    await self._panel(chat, "ℹ️ No tenés una sesión activa.\n\n" + self.v_inicio(chat)[0],
                                      self.v_inicio(chat)[1], nuevo=True)
            elif cmd == "/detener":
                if chat.sesion:
                    await self._panel(chat, *self.v_confirmar_stop(), nuevo=True)
                else:
                    await self._panel(chat, "ℹ️ No tenés una sesión activa.", self.v_inicio(chat)[1], nuevo=True)
            elif cmd == "/cancelar":
                if chat.sesion:
                    await self._panel(chat, *self.v_activa(chat), nuevo=True)
                else:
                    chat.paso, chat.editando, chat.borrador = "", False, {}
                    await self._panel(chat, *self.v_inicio(chat), nuevo=True)
            else:
                await self._panel(chat, "Comandos: /start · /estado · /detener · /cancelar",
                                  None if chat.sesion else self.v_inicio(chat)[1], nuevo=True)
            return
        if chat.sesion is None and chat.paso in PASOS:
            await self._entrada(chat, texto, message_id)
            return
        if chat.sesion:
            await self._panel(chat, *self.v_activa(chat), nuevo=True)
        elif chat.paso:
            chat.error = "Usá los botones de abajo 👇"
            await self._panel(chat, *self.v_paso(chat), nuevo=True)
        else:
            await self._panel(chat, *self.v_inicio(chat), nuevo=True)

    @staticmethod
    def _validar(paso: str, v: Optional[float], b: Dict[str, float]) -> str:
        if paso == "mesa":
            return "" if v is not None and int(v) in MESAS and v == int(v) else "Elegí una mesa con los botones."
        if v is None:
            return "No entendí el número. Escribí solo el valor (ej: 50000)."
        if paso == "capital" and v <= 0:
            return "El capital tiene que ser mayor a 0."
        if paso == "meta" and not 0 < v <= 1000:
            return "La meta tiene que ser un % mayor a 0 (ej: 5)."
        if paso == "sl" and not 0 <= v < 100:
            return "El stop loss va de 0 a 99 % (0 = sin stop loss)."
        if paso == "unidad":
            if v <= 0:
                return "La unidad tiene que ser mayor a 0."
            if "capital" in b and 3 * v > b["capital"]:
                return f"La unidad es muy alta: cada señal usa 3 unidades ({dinero(3 * v)}) y tu capital es {dinero(b['capital'])}."
        return ""

    def _guardar(self, chat: Chat, paso: str, v: Optional[float]) -> None:
        err = self._validar(paso, v, chat.borrador)
        if err:
            chat.error = err
            return
        assert v is not None
        chat.borrador[paso] = int(v) if paso == "mesa" else (round(v, 2) if paso in ("meta", "sl") else _r2(v))
        if chat.editando or paso == PASOS[-1]:
            chat.editando = False
            chat.paso = "resumen"
        else:
            chat.paso = PASOS[PASOS.index(paso) + 1]

    async def _entrada(self, chat: Chat, texto: str, message_id: Optional[int]) -> None:
        paso = chat.paso
        if paso == "sl" and texto.strip().lower() in ("no", "sin", "ninguno", "sin stop loss", "sin sl"):
            v: Optional[float] = 0.0
        else:
            v = leer_numero(texto, decimal=paso in ("meta", "sl"))
        self._guardar(chat, paso, v)
        if message_id:                                     # borra lo que escribió para que quede una sola burbuja
            try:
                await bot.delete_message(chat.id, message_id)
            except Exception:
                pass
        await self._panel(chat, *self.v_paso(chat))

    async def _callback(self, call_id: str, data: str, chat_id: Optional[int], message_id: Optional[int]) -> None:
        aviso: Optional[str] = None
        try:
            if chat_id is not None:
                chat = self._chat(chat_id)
                if message_id:
                    chat.panel_id = message_id
                aviso = await self._accion(chat, *data.partition(":")[::2])
        finally:
            try:
                await bot.answer_callback_query(call_id, text=aviso)
            except Exception:
                pass

    async def _accion(self, chat: Chat, accion: str, valor: str) -> Optional[str]:
        ses = chat.sesion
        # ---- con sesión activa ----
        if accion in ("upd", "stop", "stop_si", "stop_no"):
            if ses is None:
                await self._panel(chat, *self.v_inicio(chat))
                return "No hay una sesión activa"
            if accion == "stop":
                await self._panel(chat, *self.v_confirmar_stop())
                return None
            if accion == "stop_si":
                self.terminar(chat, "manual")
                return "Sesión detenida"
            await self._panel(chat, *self.v_activa(chat))
            return "Actualizado ✅" if accion == "upd" else None
        if ses is not None:
            await self._panel(chat, *self.v_activa(chat))
            return "Tenés una sesión activa"
        # ---- asistente ----
        if accion == "ini":
            chat.paso, chat.editando, chat.borrador = "mesa", False, {}
        elif accion == "cfg":
            chat.borrador = asdict(chat.ultima) if chat.ultima else {}
            chat.paso, chat.editando = "mesa", False
        elif accion == "rep":
            if chat.ultima is not None and 3 * chat.ultima.unidad <= chat.ultima.capital:
                await self._iniciar(chat, chat.ultima)
                return "¡Sesión iniciada!"
            chat.paso = ""
        elif accion in ("cancel", "fin"):
            chat.paso, chat.editando, chat.borrador = "", False, {}
            if accion == "fin":
                await self._panel(chat, "👋 <b>¡Listo!</b> Cuando quieras volver a jugar tocá el botón.",
                                  self.v_inicio(chat)[1])
                return None
        elif accion == "atras":
            if chat.editando or chat.paso == "modificar":
                chat.editando, chat.paso = False, "resumen"
            elif chat.paso == "resumen":
                chat.paso = PASOS[-1]
            elif chat.paso in PASOS and PASOS.index(chat.paso) > 0:
                chat.paso = PASOS[PASOS.index(chat.paso) - 1]
            else:
                chat.paso = ""
        elif accion == "mod":
            if valor in PASOS and self._borrador_completo(chat):
                chat.paso, chat.editando = valor, True
            elif valor == "volver" or not valor:
                chat.paso = "resumen" if valor == "volver" else "modificar"
        elif accion in CAMPO_DE_ACCION:
            campo = CAMPO_DE_ACCION[accion]
            if chat.paso == campo:                         # botón de una burbuja vieja: solo se redibuja
                try:
                    v: Optional[float] = float(valor)
                except ValueError:
                    v = None
                self._guardar(chat, campo, v)
        elif accion == "go":
            if chat.paso == "resumen" and self._borrador_completo(chat):
                b = chat.borrador
                if 3 * b["unidad"] > b["capital"]:
                    chat.paso, chat.editando = "unidad", True
                    chat.error = f"La unidad es muy alta: cada señal usa 3 unidades ({dinero(3 * b['unidad'])})."
                else:
                    await self._iniciar(chat, ConfigSesion(int(b["mesa"]), b["capital"], b["meta"], b["sl"], b["unidad"]))
                    return "¡Sesión iniciada! Analizando…"
        if chat.paso in ("resumen", "modificar") and not self._borrador_completo(chat):
            chat.paso = next(p for p in PASOS if p not in chat.borrador)
        await self._panel(chat, *self.v_paso(chat))
        return None

    @staticmethod
    def _borrador_completo(chat: Chat) -> bool:
        return all(p in chat.borrador for p in PASOS)




# ─── ACCESO: SOLICITUD Y APROBACIÓN DE USUARIOS ────────────────────────────────
# El bot es privado: quien no esté aprobado solo puede pedir acceso. El pedido le llega al administrador (ADMIN_ID)
# con botones ✅ Aprobar / ❌ Rechazar. Cada usuario aprobado usa el bot en su chat privado con su propia sesión
# (BotCpz ya guarda un motor, un capital y una escalera por chat). Todo lo que llega de Telegram pasa antes por
# ControlAcceso, que decide si se lo pasa a BotCpz o lo atiende acá (solicitudes, comandos del admin, /id).
MAX_LISTA = 20                                    # usuarios por mensaje en /usuarios
CMDS_ADMIN = ("/pendientes", "/usuarios", "/aprobar", "/revocar", "/exportar")

TXT_RESTRINGIDO = ("🔒 <b>Acceso restringido</b>\n"
                   "Este bot es privado: el administrador tiene que aprobar tu acceso para que puedas usarlo.\n\n"
                   "Tocá el botón para enviarle tu solicitud 👇")
TXT_ENVIADA = ("📨 <b>Solicitud enviada</b>\n"
               "El administrador la va a revisar. Apenas responda, te aviso por acá.")
TXT_PENDIENTE = ("⏳ <b>Tu solicitud está pendiente</b>\n"
                 "El administrador todavía no la revisó. Apenas responda, te aviso por acá.")
TXT_SIN_ACCESO = ("🚫 <b>No tenés acceso a este bot.</b>\n"
                  "Si creés que es un error, hablá directamente con el administrador.")
NOTA_DISCO = ("\n\n💾 <i>Sin disco persistente esta lista se borra si Render reinicia el servicio: "
              "/exportar te da la variable USUARIOS_APROBADOS para que no se pierda.</i>")


@dataclass
class Usuario:
    id: int
    nombre: str = ""
    usuario: str = ""                 # @username (sin la @)
    estado: str = "pendiente"         # pendiente · aprobado · rechazado (también es el estado de un acceso revocado)
    ts: float = 0.0                   # cuándo pidió acceso


def _nombre(u) -> str:
    """Nombre y apellido de un usuario de Telegram, recortado."""
    return " ".join(p for p in (u.first_name, u.last_name) if p)[:60]


def _quien(r: Usuario, enlace: bool = False) -> str:
    """'Nombre · @usuario · ID' listo para HTML. Con enlace=True el nombre abre el perfil, pero solo si ya lo conocemos
    (el link tg://user?id= de alguien que nunca habló con el bot lo puede rechazar Telegram)."""
    nombre = html.escape(r.nombre, quote=False) or "(sin nombre)"
    if enlace and r.nombre:
        nombre = f'<a href="tg://user?id={r.id}">{nombre}</a>'
    arroba = f" · @{html.escape(r.usuario, quote=False)}" if r.usuario else ""
    return f"{nombre}{arroba} · <code>{r.id}</code>"


class RegistroAcceso:
    """Quién pidió acceso y en qué estado está, guardado en un JSON (ACCESS_FILE).
    Ojo: en Render sin disco persistente el archivo se borra en cada reinicio; por eso los IDs de la variable
    USUARIOS_APROBADOS se cargan como aprobados al arrancar (y /exportar arma esa variable)."""

    def __init__(self, ruta: str, preaprobados: FrozenSet[int] = frozenset()):
        self.ruta = ruta
        self.usuarios: Dict[int, Usuario] = {}
        self._cargar()
        nuevos = [i for i in sorted(preaprobados) if i not in self.usuarios]
        for i in nuevos:
            self.usuarios[i] = Usuario(i, estado="aprobado", ts=time.time())
        if nuevos:
            self._guardar()

    def _cargar(self) -> None:
        try:
            with open(self.ruta, encoding="utf-8") as f:
                datos = json.load(f)
            for d in datos["usuarios"]:
                r = Usuario(int(d["id"]), str(d.get("nombre", "")), str(d.get("usuario", "")),
                            str(d.get("estado", "pendiente")), float(d.get("ts", 0)))
                self.usuarios[r.id] = r
        except FileNotFoundError:
            return
        except Exception:
            log.exception("acceso: no pude leer %s; lo dejo como .bak y arranco sin registros", self.ruta)
            self.usuarios.clear()
            try:
                os.replace(self.ruta, self.ruta + ".bak")
            except OSError:
                pass

    def _guardar(self) -> None:
        try:
            os.makedirs(os.path.dirname(os.path.abspath(self.ruta)), exist_ok=True)
            tmp = self.ruta + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump({"usuarios": [asdict(r) for r in self.usuarios.values()]}, f, ensure_ascii=False, indent=1)
            os.replace(tmp, self.ruta)                    # escritura atómica: nunca queda un archivo a medias
        except OSError:
            log.exception("acceso: no pude guardar %s (los cambios siguen en memoria hasta el próximo reinicio)",
                          self.ruta)

    def get(self, uid: int) -> Optional[Usuario]:
        return self.usuarios.get(uid)

    def estado(self, uid: int) -> str:
        r = self.usuarios.get(uid)
        return r.estado if r else ""

    def pedir(self, u) -> Usuario:
        """Registra la solicitud de un usuario de Telegram (queda pendiente)."""
        r = self.usuarios[u.id] = Usuario(u.id, _nombre(u), u.username or "", "pendiente", time.time())
        self._guardar()
        return r

    def resolver(self, uid: int, estado: str) -> Usuario:
        """Cambia el estado (y crea el registro si no existía: p. ej. /aprobar de alguien que no lo pidió)."""
        r = self.usuarios.get(uid)
        if r is None:
            r = self.usuarios[uid] = Usuario(uid, ts=time.time())
        r.estado = estado
        self._guardar()
        return r

    def refrescar(self, u) -> None:
        """Actualiza nombre y @usuario si cambiaron (también completa los aprobados por la variable de entorno)."""
        r = self.usuarios.get(u.id)
        if r is None:
            return
        nombre, usuario = _nombre(u), u.username or ""
        if (nombre, usuario) != (r.nombre, r.usuario):
            r.nombre, r.usuario = nombre, usuario
            self._guardar()

    def por_estado(self, estado: str) -> List[Usuario]:
        return sorted((r for r in self.usuarios.values() if r.estado == estado), key=lambda r: r.ts)


class ControlAcceso:
    """Se pone delante de BotCpz: solo deja pasar a los aprobados, recibe las solicitudes y atiende al administrador."""

    def __init__(self, registro: RegistroAcceso):
        self.registro = registro
        self._avisado: Dict[int, float] = {}          # último aviso «sin acceso» por usuario (antirráfaga)

    def tiene_acceso(self, uid: int) -> bool:
        return uid in ADMIN_IDS or self.registro.estado(uid) == "aprobado"

    # ---------------- utilidades ----------------
    @staticmethod
    async def _decir(uid: int, texto: str, kb=None) -> bool:
        """Le escribe a un usuario; si no se puede (p. ej. bloqueó el bot) lo deja en el log y sigue."""
        try:
            await send_msg(uid, texto, kb)
            return True
        except Exception as e:
            log.warning("acceso: no pude escribirle a %s (%s)", uid, e)
            return False

    @staticmethod
    async def _responder(call_id: str, texto: Optional[str] = None, alerta: bool = False) -> None:
        try:
            await bot.answer_callback_query(call_id, text=texto, show_alert=alerta)
        except Exception:
            pass

    @staticmethod
    def _nota_disco() -> str:
        return "" if DATA_DIR else NOTA_DISCO

    @staticmethod
    def _aviso_preaprobado(uid: int) -> str:
        if uid not in PREAPROBADOS:
            return ""
        return ("\n\n⚠️ Está en la variable <b>USUARIOS_APROBADOS</b>: sacalo de ahí, si no vuelve a tener acceso "
                "cuando se reinicie el servicio.")

    @staticmethod
    def _kb_decidir(uid: int):
        return teclado([[("✅ Aprobar", f"acc_ok:{uid}"), ("❌ Rechazar", f"acc_no:{uid}")]])

    def _muy_seguido(self, uid: int) -> bool:
        """Antirráfaga: a quien no tiene acceso se le contesta como mucho una vez cada 2 segundos."""
        ahora = time.time()
        if ahora - self._avisado.get(uid, 0.0) < 2.0:
            return True
        if len(self._avisado) > 5000:
            self._avisado.clear()
        self._avisado[uid] = ahora
        return False

    # ---------------- mensajes de texto ----------------
    async def mensaje(self, m) -> bool:
        """True si el mensaje ya quedó atendido acá (grupo, /id, comando del admin o usuario sin acceso)."""
        u = m.from_user
        if u is None or u.is_bot or m.chat.type != "private":
            return True                                   # el bot solo atiende chats privados
        texto = (m.text or "").strip()
        partes = texto.split()
        cmd = partes[0].split("@")[0].lower() if partes and texto.startswith("/") else ""
        if cmd == "/id":
            await self._decir(u.id, f"🆔 Tu ID de Telegram es <code>{u.id}</code>")
            return True
        if u.id in ADMIN_IDS and cmd in CMDS_ADMIN:
            await self._comando_admin(u.id, cmd, partes[1:])
            return True
        if self.tiene_acceso(u.id):
            self.registro.refrescar(u)
            return False                                  # sigue su camino normal hacia BotCpz
        await self._sin_acceso(u)
        return True

    async def _sin_acceso(self, u) -> None:
        if self._muy_seguido(u.id):
            return
        if not ADMIN_IDS:                                 # sin administrador nadie puede ser aprobado
            await self._decir(u.id, "⚙️ <b>Bot en configuración</b>\nTodavía no tiene un administrador asignado.\n\n"
                                    f"Si sos el dueño: tu ID es <code>{u.id}</code>. Cargalo en la variable "
                                    "<b>ADMIN_ID</b> del servicio y reiniciá.")
            return
        reg = self.registro.get(u.id)
        if reg is None:
            await self._decir(u.id, TXT_RESTRINGIDO, teclado([[("🔑 SOLICITAR ACCESO", "acc_pedir")]]))
        elif reg.estado == "pendiente":
            await self._decir(u.id, TXT_PENDIENTE)
        else:
            await self._decir(u.id, TXT_SIN_ACCESO)

    # ---------------- botones ----------------
    async def callback(self, call) -> bool:
        """True si el botón ya quedó atendido acá (solicitud, botones del admin o usuario sin acceso)."""
        u, msg = call.from_user, call.message
        if u is None or u.is_bot or msg is None or msg.chat.type != "private":
            await self._responder(call.id)
            return True
        accion, _, valor = (call.data or "").partition(":")
        if accion.startswith("acc_"):
            await self._accion(call, u, msg, accion, valor)
            return True
        if self.tiene_acceso(u.id):
            self.registro.refrescar(u)
            return False                                  # sigue su camino normal hacia BotCpz
        await self._responder(call.id, "🔒 No tenés acceso. Mandá /start para ver el estado de tu solicitud.",
                              alerta=True)
        return True

    async def _accion(self, call, u, msg, accion: str, valor: str) -> None:
        if accion == "acc_pedir":
            await self._pedir(call, u, msg)
            return
        if u.id not in ADMIN_IDS:                         # todo lo demás es solo del administrador
            await self._responder(call.id, "Solo el administrador puede hacer eso.", alerta=True)
            return
        cid, mid = msg.chat.id, msg.message_id
        uid = int(valor) if valor.isascii() and valor.isdigit() else 0
        if not uid and accion != "acc_lista":
            await self._responder(call.id)
            return
        if accion in ("acc_ok", "acc_no"):
            reg = self.registro.get(uid)
            if reg is not None and reg.estado != "pendiente":        # botón viejo o ya resuelto por otro admin
                await self._responder(call.id, "Esa solicitud ya fue resuelta.", alerta=True)
                await edit_msg(cid, mid, f"ℹ️ <b>Solicitud ya resuelta</b> ({reg.estado})\n{_quien(reg, True)}")
                return
            if accion == "acc_ok":
                reg, _ = await self._aprobar(uid)
                await self._responder(call.id, "Aprobado ✅")
                await edit_msg(cid, mid, f"✅ <b>Aprobado</b>\n{_quien(reg, True)}{self._nota_disco()}")
            else:
                reg = self.registro.resolver(uid, "rechazado")
                await self._responder(call.id, "Rechazado")
                await self._decir(uid, TXT_SIN_ACCESO)
                await edit_msg(cid, mid, f"❌ <b>Rechazado</b>\n{_quien(reg, True)}")
        elif accion == "acc_lista":
            await self._responder(call.id)
            await edit_msg(cid, mid, *self._vista_usuarios())
        elif accion == "acc_rev":                         # pide confirmación antes de revocar
            reg = self.registro.get(uid)
            if reg is None or reg.estado != "aprobado":
                await self._responder(call.id, "Ese usuario ya no tiene acceso.", alerta=True)
                await edit_msg(cid, mid, *self._vista_usuarios())
            else:
                await self._responder(call.id)
                await edit_msg(cid, mid, f"¿Revocar el acceso de {_quien(reg)}?\nSi tiene una sesión activa, se detiene.",
                               teclado([[("✅ Sí, revocar", f"acc_rev_si:{uid}"), ("↩️ Volver", "acc_lista")]]))
        elif accion == "acc_rev_si":
            res = await self._revocar(uid)
            await self._responder(call.id, "Acceso revocado 🚫" if res else "Ese usuario ya no tiene acceso.")
            await edit_msg(cid, mid, *self._vista_usuarios())
            if res and uid in PREAPROBADOS:
                await self._decir(cid, self._aviso_preaprobado(uid).strip())

    async def _pedir(self, call, u, msg) -> None:
        """Un usuario toca «Solicitar acceso»."""
        if not ADMIN_IDS:
            await self._responder(call.id, "El bot todavía no tiene administrador.", alerta=True)
            return
        if self.tiene_acceso(u.id):
            await self._responder(call.id, "Ya tenés acceso ✅ Mandá /start", alerta=True)
            return
        reg = self.registro.get(u.id)
        if reg is not None and reg.estado != "pendiente":
            await self._responder(call.id, "No tenés acceso a este bot.", alerta=True)
            return
        if reg is None:                                   # una sola solicitud por usuario: tocar de nuevo no repite el aviso
            reg = self.registro.pedir(u)
            log.info("acceso: solicitud de %s (%s)", reg.id, reg.nombre or "sin nombre")
            await self._avisar_admins(reg)
        await self._responder(call.id, "Solicitud enviada ✅")
        await edit_msg(msg.chat.id, msg.message_id, TXT_ENVIADA)

    async def _avisar_admins(self, reg: Usuario) -> None:
        texto = "🔔 <b>Nueva solicitud de acceso</b>\n" + _quien(reg, True)
        llegaron = 0
        for aid in sorted(ADMIN_IDS):
            llegaron += await self._decir(aid, texto, self._kb_decidir(reg.id))
        if not llegaron:
            log.warning("acceso: la solicitud de %s no le llegó a ningún admin (¿abrieron el bot con /start?). "
                        "Queda en /pendientes.", reg.id)

    # ---------------- aprobar / revocar ----------------
    async def _aprobar(self, uid: int) -> Tuple[Usuario, bool]:
        """Da el acceso y le avisa al usuario. Devuelve (registro, si le llegó el aviso)."""
        reg = self.registro.resolver(uid, "aprobado")
        log.info("acceso: %s aprobado", uid)
        llego = await self._decir(uid, "✅ <b>¡Tu acceso fue aprobado!</b>\nYa podés usar el bot.")
        if llego and cpz is not None:
            await self._decir(uid, *cpz.v_inicio(cpz._chat(uid)))
        return reg, llego

    async def _revocar(self, uid: int) -> Optional[Tuple[Usuario, bool]]:
        """Quita el acceso, frena su sesión (si tiene) y se lo avisa. None si no estaba aprobado."""
        reg = self.registro.get(uid)
        if reg is None or reg.estado != "aprobado":
            return None
        self.registro.resolver(uid, "rechazado")
        chat = cpz.chats.get(uid) if cpz is not None else None
        con_sesion = False
        if cpz is not None and chat is not None and chat.sesion is not None:
            cpz.terminar(chat, "bloqueo")                 # corta la sesión sin los mensajes de cierre habituales
            con_sesion = True
        log.info("acceso: %s revocado%s", uid, " (se detuvo su sesión)" if con_sesion else "")
        await self._decir(uid, "🚫 <b>Tu acceso fue revocado.</b>\n"
                               + ("⏹ Tu sesión en curso se detuvo.\n" if con_sesion else "")
                               + "Si creés que es un error, hablá directamente con el administrador.")
        return reg, con_sesion

    # ---------------- comandos del administrador ----------------
    async def _comando_admin(self, aid: int, cmd: str, args: List[str]) -> None:
        if cmd == "/pendientes":
            await self._pendientes(aid)
        elif cmd == "/usuarios":
            await self._decir(aid, *self._vista_usuarios())
        elif cmd == "/exportar":
            ids = [r.id for r in self.registro.por_estado("aprobado")]
            if ids:
                await self._decir(aid, "💾 Pegá esta línea en las variables del servicio en Render para que los "
                                       "aprobados sobrevivan a un reinicio:\n\n"
                                       f"<code>USUARIOS_APROBADOS={','.join(map(str, ids))}</code>")
            else:
                await self._decir(aid, "Todavía no hay usuarios aprobados.")
        else:                                             # /aprobar ID · /revocar ID
            uid = int(args[0]) if len(args) == 1 and args[0].isascii() and args[0].isdigit() else 0
            if not uid:
                await self._decir(aid, f"Uso: <code>{cmd} ID</code>\nEl ID aparece en la solicitud y en /usuarios.")
            elif cmd == "/aprobar":
                await self._decir(aid, await self._aprobar_cmd(uid))
            else:
                await self._decir(aid, await self._revocar_cmd(uid))

    async def _aprobar_cmd(self, uid: int) -> str:
        reg = self.registro.get(uid)
        if uid in ADMIN_IDS or (reg is not None and reg.estado == "aprobado"):
            return "ℹ️ Ese usuario ya tiene acceso."
        reg, llego = await self._aprobar(uid)
        txt = f"✅ <b>Aprobado</b>\n{_quien(reg, True)}"
        if not llego:
            txt += "\n⚠️ No pude avisarle (todavía no abrió el bot). Va a tener acceso apenas mande /start."
        return txt + self._nota_disco()

    async def _revocar_cmd(self, uid: int) -> str:
        res = await self._revocar(uid)
        if res is None:
            return "ℹ️ No hay un usuario aprobado con ese ID."
        reg, con_sesion = res
        return (f"🚫 <b>Acceso revocado</b>\n{_quien(reg)}"
                + ("\n⏹ Se detuvo su sesión en curso." if con_sesion else "")
                + self._aviso_preaprobado(uid))

    async def _pendientes(self, aid: int) -> None:
        pend = self.registro.por_estado("pendiente")
        if not pend:
            await self._decir(aid, "✅ No hay solicitudes pendientes.")
            return
        for r in pend[:10]:
            await self._decir(aid, "🔔 <b>Solicitud pendiente</b>\n" + _quien(r, True), self._kb_decidir(r.id))
        if len(pend) > 10:
            await self._decir(aid, f"… y {len(pend) - 10} más. Resolvé estas y mandá /pendientes otra vez.")

    def _vista_usuarios(self) -> Tuple[str, Any]:
        """Lista de aprobados con un botón 🚫 numerado por usuario (texto, teclado)."""
        aprobados = self.registro.por_estado("aprobado")
        if not aprobados:
            return "👥 Todavía no hay usuarios aprobados.", None
        activos = {i for i, c in cpz.chats.items() if c.sesion} if cpz is not None else set()
        visibles = aprobados[:MAX_LISTA]
        lineas = [f"👥 <b>Usuarios con acceso</b> ({len(aprobados)})",
                  "🎰 = sesión activa · tocá 🚫 y el número para revocar\n"]
        lineas += [f"{n}. {_quien(r)}{' 🎰' if r.id in activos else ''}" for n, r in enumerate(visibles, 1)]
        if len(aprobados) > MAX_LISTA:
            lineas.append(f"\n… y {len(aprobados) - MAX_LISTA} más (usá /revocar ID).")
        botones = [(f"🚫 {n}", f"acc_rev:{r.id}") for n, r in enumerate(visibles, 1)]
        return "\n".join(lineas), teclado([botones[i:i + 4] for i in range(0, len(botones), 4)])


# ─── MENSAJES Y BOTONES DE TELEGRAM ────────────────────────────────────────────
# Un solo manejador de texto (comandos /start /estado /detener /cancelar y los valores que escribe el usuario)
# y uno de botones. La lógica de la sesión está en BotCpz; ControlAcceso va antes y deja pasar solo a los aprobados.
@bot.message_handler(func=lambda m: True, content_types=['text'])
async def on_text(message):
    if cpz is not None and acceso is not None and not await acceso.mensaje(message):
        await cpz.mensaje(message)


@bot.callback_query_handler(func=lambda c: True)
async def on_callback(call):
    if cpz is not None and acceso is not None:
        if not await acceso.callback(call):
            await cpz.callback(call)
        return
    try:
        await bot.answer_callback_query(call.id, text="El bot está arrancando, probá en unos segundos")
    except Exception:
        pass


# ─── FLASK ─────────────────────────────────────────────────────────────────────
@flask_app.route('/')
def home():
    return f"CPZ RULETAS Bot {BOT_VERSION} — mesas {' · '.join(map(str, MESAS))}", 200


@flask_app.route('/webhook', methods=['POST'])
def webhook():
    if request.headers.get("X-Telegram-Bot-Api-Secret-Token") != WEBHOOK_SECRET:
        return "Forbidden", 403
    if _main_loop is None:
        return "Arrancando", 503                       # Telegram reintenta solo
    try:
        update = types.Update.de_json(request.get_json(force=True))
        asyncio.run_coroutine_threadsafe(bot.process_new_updates([update]), _main_loop)
        return '', 200
    except Exception as e:
        logger.error(f"Webhook error: {e}")
        return "Error interno", 500


@flask_app.route('/health')
def health():
    chats = list(cpz.chats.values()) if cpz else []
    return {
        "status": "ok", "version": BOT_VERSION, "uptime_s": int(time.time() - INICIO),
        "sesiones_activas": sum(1 for c in chats if c.sesion),
        "mesas": {str(c): {"nombre": f.nombre, "conectada": f.conectado, "estado": f.estado,
                           "historial": len(f.hist), "ultimo": f.ultimo} for c, f in list(feeds.items())},
    }, 200


@flask_app.route('/ping')
def ping():
    return 'pong', 200


# ─── TAREAS DE FONDO ───────────────────────────────────────────────────────────
async def self_ping_loop():
    """Pide /ping a la URL pública cada PING_MINUTOS para que Render no duerma el servicio."""
    render_url = os.environ.get('RENDER_EXTERNAL_URL', '') or os.environ.get('PING_URL', '')
    if not render_url:
        return
    url = f"{render_url.rstrip('/')}/ping"
    while True:
        await asyncio.sleep(PING_MINUTOS * 60)
        try:
            async with aiohttp.ClientSession() as s:
                async with s.get(url, timeout=aiohttp.ClientTimeout(total=15)) as r:
                    logger.info(f"Self-ping OK: {r.status}")
        except Exception as e:
            logger.warning(f"Self-ping falló: {e}")


async def heartbeat_loop():
    """Cada 5 min deja en el log el estado de las mesas y de las sesiones."""
    while True:
        await asyncio.sleep(300)
        activas = sum(1 for c in list(cpz.chats.values()) if c.sesion) if cpz else 0
        mesas = " | ".join(f"{c}: {'🟢' if f.conectado else '🔴'} {len(f.hist)} giros" for c, f in feeds.items())
        logger.info(f"[{BOT_VERSION}] ♥ sesiones activas={activas} | {mesas}")


async def registrar_comandos():
    comandos = [
        types.BotCommand('start', '🎰 Menú · iniciar sesión'),
        types.BotCommand('estado', '📊 Ver la sesión activa'),
        types.BotCommand('detener', '⏹ Detener la sesión'),
        types.BotCommand('cancelar', '❌ Cancelar la configuración'),
    ]
    for ambito in (None, types.BotCommandScopeAllPrivateChats()):
        try:
            await bot.set_my_commands(comandos, scope=ambito)
        except Exception as e:
            logger.warning(f"No se pudo registrar comandos en {type(ambito).__name__}: {e}")
    try:
        await bot.set_chat_menu_button(menu_button=types.MenuButtonCommands())
    except Exception as e:
        logger.warning(f"No se pudo fijar el botón de menú: {e}")
    de_admin = [                                              # el menú extra lo ve solo cada administrador
        types.BotCommand('pendientes', '🔔 Solicitudes de acceso pendientes'),
        types.BotCommand('usuarios', '👥 Usuarios con acceso (y revocar)'),
        types.BotCommand('aprobar', '✅ Aprobar por ID'),
        types.BotCommand('revocar', '🚫 Revocar por ID'),
        types.BotCommand('exportar', '💾 Lista para USUARIOS_APROBADOS'),
    ]
    for admin in sorted(ADMIN_IDS):
        try:
            await bot.set_my_commands(comandos + de_admin, scope=types.BotCommandScopeChat(admin))
        except Exception as e:                                # p. ej. el admin todavía no abrió el bot con /start
            logger.warning(f"No se pudo registrar el menú de admin para {admin}: {e}")
    logger.info("✅ Menú de comandos actualizado: " + ", ".join('/' + c.command for c in comandos))


async def validar_token() -> bool:
    for intento in range(1, 6):
        try:
            me = await bot.get_me()
            logger.info(f"✅ Bot @{me.username} listo")
            return True
        except Exception as e:
            if tg_codigo(e) == 401:
                logger.error("❌ BOT_TOKEN inválido (401). Revisá la variable de entorno en Render.")
                return False
            logger.warning(f"No se pudo consultar al bot (intento {intento}/5): {e}")
            await asyncio.sleep(5 * intento)
    return False


async def configurar_webhook(render_url: str) -> None:
    url = f"{render_url}/webhook"
    for intento in range(1, 6):
        try:
            await bot.remove_webhook()
            await asyncio.sleep(1)
            await bot.set_webhook(url=url, secret_token=WEBHOOK_SECRET, allowed_updates=ACTUALIZACIONES)
            logger.info(f"✅ Webhook: {url}")
            return
        except Exception as e:
            logger.warning(f"No se pudo fijar el webhook (intento {intento}/5): {e}")
            await asyncio.sleep(5 * intento)
    logger.error("❌ No se pudo fijar el webhook: el bot no va a recibir mensajes. Revisá la URL del servicio.")


# ─── MAIN ──────────────────────────────────────────────────────────────────────
async def main_async():
    global _main_loop, cpz, acceso
    _main_loop = asyncio.get_running_loop()
    logger.info(f"🤖 Iniciando CPZ RULETAS Bot {BOT_VERSION} — mesas {', '.join(map(str, MESAS))}, "
                f"escalera hasta {MAX_NIVEL} u., {INTENTOS} intentos por señal")
    if not await validar_token():
        return
    http = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=None, sock_connect=20, connect=30))
    feeds.update({c: FeedMesa(c, http) for c in MESAS})       # un WebSocket por mesa, siempre conectado
    cpz = BotCpz(feeds)
    acceso = ControlAcceso(RegistroAcceso(ACCESS_FILE, PREAPROBADOS))
    logger.info(f"🔐 Acceso: {len(ADMIN_IDS)} admin(s) · {len(acceso.registro.por_estado('aprobado'))} aprobados · "
                f"{len(acceso.registro.por_estado('pendiente'))} pendientes · archivo {ACCESS_FILE}")
    if not ADMIN_IDS:
        logger.warning("⚠️ Falta ADMIN_ID (tu ID numérico de Telegram, no el @usuario): sin administrador nadie puede ser "
                       "aprobado. Mandale /id al bot para ver tu ID, cargalo en ADMIN_ID y reiniciá el servicio.")
    await registrar_comandos()
    tareas = [asyncio.create_task(f.alimentador.correr(), name=f"mesa-{c}") for c, f in feeds.items()]
    tareas.append(asyncio.create_task(heartbeat_loop(), name="heartbeat"))
    tareas.append(asyncio.create_task(self_ping_loop(), name="self-ping"))

    parar = asyncio.Event()                                   # Render manda SIGTERM antes de reiniciar
    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            _main_loop.add_signal_handler(sig, parar.set)
        except (NotImplementedError, RuntimeError, ValueError):   # Windows o hilo secundario (gunicorn)
            pass
    try:
        render_url = os.environ.get('RENDER_EXTERNAL_URL', '').rstrip('/')
        if render_url:
            await configurar_webhook(render_url)
        else:
            logger.warning("⚠️ Usando polling (dev local)")
            await bot.remove_webhook()
            tareas.append(asyncio.create_task(
                bot.infinity_polling(skip_pending=True, allowed_updates=ACTUALIZACIONES), name="polling"))
        await parar.wait()
        logger.info("Deteniendo…")
        await cpz.avisar_reinicio()
    finally:
        await cpz.mensajero.cerrar()
        for f in feeds.values():
            await f.alimentador.detener()
        for t in tareas:
            t.cancel()
        await asyncio.gather(*tareas, return_exceptions=True)
        await http.close()
        try:
            await bot.close_session()
        except Exception:
            pass


def run_flask():
    logging.getLogger("werkzeug").setLevel(logging.WARNING)      # sin una línea de log por cada /ping
    port = int(os.environ.get('PORT', 8080))
    flask_app.run(host='0.0.0.0', port=port, debug=False, use_reloader=False)


# Alias para gunicorn ("gunicorn main:app"): si el servicio se inicia así, este archivo se IMPORTA (no se ejecuta
# como script), por eso el bot arranca en un hilo de fondo. Con gunicorn usá SIEMPRE un solo worker (--workers 1);
# con varios, cada worker levantaría su propio bot y las señales llegarían duplicadas.
app = flask_app
_bot_thread_started = False


def _start_bot_thread():
    global _bot_thread_started
    if _bot_thread_started:
        return
    _bot_thread_started = True
    threading.Thread(target=lambda: asyncio.run(main_async()), daemon=True, name="bot-main").start()


if __name__ == '__main__':
    # Inicio directo: python main.py
    threading.Thread(target=run_flask, daemon=True).start()
    asyncio.run(main_async())
elif os.environ.get("DISABLE_AUTOSTART") != "1":
    # Inicio con gunicorn: gunicorn main:app --workers 1 --threads 4 --timeout 120
    _start_bot_thread()
