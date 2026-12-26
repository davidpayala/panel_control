"""
shalom_registro.py — Registra en Shalom PRO (pro.shalom.pe) los envíos por agencia de las ventas del panel.

Pasos que hace (los mismos que se hacían a mano):
  1. Registra → Registro individual.
  2. Caja Paquete XXS (solo lentes) o Caja Paquete XS (si hay al menos una peluca).
  3. Origen: LIMA / LIMA / SAN MARTIN DE PORRES / AV JOSE GRANDA CDRA. 25 · Destino: la agencia del cliente.
  4. Sin envío sobreprotegido y sin comprobante.
  5. Remitente ya registrado. Destinatario por DNI:
       · si Shalom lo encuentra, se corrobora con lo que muestra (iniciales y últimos dígitos del celular);
       · si no, se consulta el nombre oficial del DNI en SUNAT (igual que las boletas) y se llenan sus datos.
  6. Cobro seguro solo si es contraentrega: monto de los productos sin el envío.
  7. Declara «Ropa» (pelucas) o «Cosméticos / Bisutería» (lentes) y la clave de 4 dígitos de la venta.
  8. Verifica que el rótulo se pueda descargar (no lo guarda).
Guarda el Nro. de orden y el código en shalom_registros: así la foto de la guía se asocia sola a la venta.

La sesión de Shalom se guarda en ~/.shalom_estado.json (si vence, vuelve a entrar con SHALOM_USER / SHALOM_PASSWORD).
Capturas de cada registro en ~/shalom_capturas.

Uso:
    python shalom_registro.py --venta 632            # registra esa venta
    python shalom_registro.py --ventas 632,633       # varias, una tras otra (lo usa el botón del panel)
    python shalom_registro.py --venta 632 --simular  # llena todo y se detiene ANTES de registrar
    python shalom_registro.py --plan 632             # solo muestra qué haría (no abre Shalom)
    python shalom_registro.py --actualizar-agencias  # relee todas las agencias (cron: día 1 de cada mes)
"""
import argparse
import fcntl
import json
import os
import re
import sys
import time
import unicodedata
from datetime import datetime

from dotenv import load_dotenv
from sqlalchemy import text

_raiz = os.path.dirname(os.path.abspath(__file__))
load_dotenv(os.path.join(_raiz, ".env"))
sys.path.insert(0, _raiz)

from database import engine

URL = "https://pro.shalom.pe"
ESTADO_SESION = os.path.expanduser("~/.shalom_estado.json")
CAPTURAS = os.path.expanduser("~/shalom_capturas")
TERMINALES_CACHE = os.path.expanduser("~/.shalom_terminales.json")
LOCK = os.path.expanduser("~/.shalom_registro.lock")
LIBS_EXTRA = os.path.expanduser("~/libs_extra/x/usr/lib/x86_64-linux-gnu")
USER_AGENT = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
              "(KHTML, like Gecko) Chrome/140.0.0.0 Safari/537.36")

ORIGEN = "LIMA / LIMA / SAN MARTIN DE PORRES / AV JOSE GRANDA CDRA. 25"
CAJA_LENTES, CAJA_PELUCAS = "Caja Paquete XXS", "Caja Paquete XS"
CAJAS = ["Caja Paquete XXS", "Caja Paquete XS", "Caja Paquete S", "Caja Paquete M", "Caja Paquete L"]
SUFIJO_AEREO = " - AEREO"     # Shalom muestra así la variante aérea de las agencias que la tienen
DECLARA_LENTES, DECLARA_PELUCAS = "Cosméticos / Bisutería (Uso personal)", "Ropa (Uso personal)"

PENDIENTE_SQL = ("COALESCE(CASE WHEN TRIM(v.pendiente_pago::text) ~ '^-?[0-9]+([.][0-9]+)?$' "
                 "THEN TRIM(v.pendiente_pago::text)::numeric END, 0)")


class Revisar(Exception):
    """Algo no cuadra: no se registra y queda para revisar en el panel."""


# ==========================================
# Base de datos
# ==========================================
_tablas_listas = False
_COLUMNAS_NECESARIAS = {("direcciones", "shalom_destino"), ("direcciones", "shalom_destino_auto"),
                        ("shalom_registros", "monto_envio"), ("shalom_registros", "aereo"), ("shalom_registros", "origen"),
                        ("shalom_agencias", "ter_id")}


def _faltan_columnas(conn):
    hay = conn.execute(text("""
        SELECT table_name, column_name FROM information_schema.columns
        WHERE table_schema = current_schema() AND table_name IN ('direcciones', 'shalom_registros', 'shalom_agencias')
    """)).fetchall()
    return _COLUMNAS_NECESARIAS - {tuple(f) for f in hay}


def asegurar_tablas():
    """Crea tablas y columnas solo si faltan. ALTER TABLE bloquea la tabla entera aunque la columna ya exista: repetirlo
    en cada recarga del panel producía «deadlock detected» cuando dos procesos coincidían.
    Al agregar una columna nueva abajo, ponerla también en _COLUMNAS_NECESARIAS."""
    global _tablas_listas
    if _tablas_listas:
        return
    with engine.connect() as conn:
        faltan = _faltan_columnas(conn)
    if faltan:
        _crear_tablas()
    _tablas_listas = True


def _crear_tablas():
    with engine.begin() as conn:
        # Un solo proceso a la vez; se libera al terminar la transacción
        conn.execute(text("SELECT pg_advisory_xact_lock(hashtext('shalom_registro.asegurar_tablas'))"))
        conn.execute(text("""
            CREATE TABLE IF NOT EXISTS shalom_registros (
                id SERIAL PRIMARY KEY,
                id_venta INTEGER NOT NULL,
                estado TEXT NOT NULL DEFAULT 'en_proceso',   -- en_proceso / registrado / revisar / error
                nro_orden TEXT,
                codigo TEXT,
                registro TEXT,            -- «V916 - 107282944»
                destino TEXT,
                caja TEXT,
                cobro NUMERIC,
                detalle TEXT,
                creado TIMESTAMP DEFAULT NOW(),
                actualizado TIMESTAMP DEFAULT NOW()
            )
        """))
        conn.execute(text("CREATE INDEX IF NOT EXISTS idx_shalom_registros_venta ON shalom_registros (id_venta)"))
        conn.execute(text("ALTER TABLE direcciones ADD COLUMN IF NOT EXISTS shalom_destino TEXT"))
        conn.execute(text("ALTER TABLE direcciones ADD COLUMN IF NOT EXISTS shalom_destino_auto BOOLEAN DEFAULT FALSE"))
        conn.execute(text("ALTER TABLE shalom_registros ADD COLUMN IF NOT EXISTS monto_envio NUMERIC"))
        conn.execute(text("ALTER TABLE shalom_registros ADD COLUMN IF NOT EXISTS aereo BOOLEAN DEFAULT FALSE"))
        conn.execute(text("ALTER TABLE shalom_registros ADD COLUMN IF NOT EXISTS origen TEXT"))
        conn.execute(text("""
            CREATE TABLE IF NOT EXISTS shalom_agencias (
                ter_id INTEGER PRIMARY KEY,
                nombre TEXT NOT NULL,          -- como aparece en Shalom: «TACNA / TACNA / TACNA / AV  VIGIL»
                departamento TEXT, provincia TEXT, distrito TEXT, lugar TEXT,
                direccion TEXT,                -- dirección real con referencia (la misma de shalom.com.pe/agencias)
                horario TEXT, telefono TEXT, latitud TEXT, longitud TEXT,
                aereo BOOLEAN DEFAULT FALSE, es_origen BOOLEAN DEFAULT FALSE, es_destino BOOLEAN DEFAULT FALSE,
                activo BOOLEAN DEFAULT TRUE,
                visto TIMESTAMP DEFAULT NOW(), creado TIMESTAMP DEFAULT NOW()
            )
        """))


def datos_venta(conn, id_venta):
    v = conn.execute(text(f"""
        SELECT v.id_venta, v.id_cliente, v.clave_seguridad, v.total_venta, COALESCE(v.costo_envio, 0) AS costo_envio, v.nota,
               {PENDIENTE_SQL} AS pendiente, v.tipo_envio, v.anulado, c.nombre_corto, c.nombre, c.apellido
        FROM ventas v JOIN clientes c ON c.id_cliente = v.id_cliente WHERE v.id_venta = :v
    """), {"v": id_venta}).mappings().fetchone()
    if not v:
        raise Revisar(f"no existe la venta {id_venta}")
    d = conn.execute(text("""
        SELECT id_direccion, nombre_receptor, telefono_receptor, dni_receptor, agencia_nombre, sede_entrega, shalom_destino,
               COALESCE(shalom_destino_auto, FALSE) AS shalom_destino_auto
        FROM direcciones WHERE id_cliente = :c AND activo = TRUE ORDER BY es_principal DESC, id_direccion DESC LIMIT 1
    """), {"c": v["id_cliente"]}).mappings().fetchone()
    items = conn.execute(text("""
        SELECT COALESCE(d.macro_categoria, '') AS macro, COALESCE(p.categoria, '') AS cat, d.subtotal
        FROM detalleventa d LEFT JOIN variantes var ON var.sku = d.sku LEFT JOIN productos p ON p.id_producto = var.id_producto
        WHERE d.id_venta = :v
    """), {"v": id_venta}).mappings().fetchall()
    return dict(v), (dict(d) if d else None), [dict(i) for i in items]


# ==========================================
# Destino: sede escrita por el cliente → agencia de Shalom
# ==========================================
_STOP = set("agencia agencias shalom oficina of sede av avenida jr jiron calle ca psje pasaje de del la las los el y a en "
            "cdra cuadra km frente costado parad paradero".split())


def _norm(s):
    s = unicodedata.normalize('NFKD', str(s or '').lower()).encode('ascii', 'ignore').decode()
    return re.sub(r'[^a-z0-9 ]', ' ', s)


def _tokens(s):
    # «CO» es la central de la ciudad (Centro de Operaciones); «central» se trata igual
    return [_ABREV.get(w, w) for w in _norm(s).split() if w not in _STOP and len(w) > 1]


_GENERICAS = {"santa", "santo", "san", "nuevo", "nueva", "alto", "alta", "bajo", "baja", "norte", "sur", "este", "oeste",
              "parque", "plaza", "mercado", "urbanizacion", "jr", "av", "calle", "psj", "ovalo", "cruce", "entrada",
              "terminal", "grande", "chico", "villa", "pueblo", "ciudad", "barrio", "zona", "sector", "1", "2", "3"}

# abreviaturas que usa Shalom en sus nombres; «central»/«centro» = CO (central de la ciudad)
_ABREV = {"central": "co", "centro": "co", "parq": "parque", "urb": "urbanizacion", "prolong": "prolongacion",
          "prol": "prolongacion", "pdro": "paradero", "mcdo": "mercado", "sta": "santa", "sto": "santo"}


def terminales(origen=False):
    """Agencias de Shalom (destino, o de origen si origen=True), desde la tabla shalom_agencias."""
    try:
        with engine.connect() as conn:
            filas = conn.execute(text(f"""
                SELECT nombre, lugar, direccion, distrito AS zona, provincia, departamento, aereo, horario
                FROM shalom_agencias WHERE activo AND {'es_origen' if origen else 'es_destino'}
                ORDER BY departamento, provincia, distrito, lugar
            """)).mappings().fetchall()
        if filas:
            return [dict(f) for f in filas]
    except Exception:
        pass
    if origen:
        return []
    try:
        with open(TERMINALES_CACHE) as f:
            datos = json.load(f)
        if time.time() - datos.get("t", 0) < 7 * 86400:
            return datos["lista"]
    except Exception:
        pass
    return []


def guardar_agencias(mapa):
    """Guarda la lista que entrega Shalom PRO. Devuelve (nuevas, cerradas, total)."""
    asegurar_tablas()
    vistos, nuevas = [], []
    with engine.begin() as conn:
        for t in mapa:
            if not t.get("ter_id") or not t.get("nombre"):
                continue
            partes = [x.strip() for x in t["nombre"].split(" / ")]
            partes += [""] * (4 - len(partes))
            r = conn.execute(text("""
                INSERT INTO shalom_agencias (ter_id, nombre, departamento, provincia, distrito, lugar, direccion, horario,
                                             telefono, latitud, longitud, aereo, es_origen, es_destino, activo, visto)
                VALUES (:id, :n, :dep, :prov, :dist, :lug, :dir, :hor, :tel, :lat, :lng, :aer, :ori, :des, TRUE, NOW())
                ON CONFLICT (ter_id) DO UPDATE SET nombre = EXCLUDED.nombre, departamento = EXCLUDED.departamento,
                    provincia = EXCLUDED.provincia, distrito = EXCLUDED.distrito, lugar = EXCLUDED.lugar,
                    direccion = EXCLUDED.direccion, horario = EXCLUDED.horario, telefono = EXCLUDED.telefono,
                    latitud = EXCLUDED.latitud, longitud = EXCLUDED.longitud, aereo = EXCLUDED.aereo,
                    es_origen = EXCLUDED.es_origen, es_destino = EXCLUDED.es_destino, activo = TRUE, visto = NOW()
                RETURNING (xmax = 0) AS nueva
            """), {"id": int(t["ter_id"]), "n": t["nombre"].strip(), "dep": partes[0], "prov": partes[1],
                   "dist": partes[2], "lug": " / ".join(partes[3:]).strip(" /"), "dir": (t.get("direccion") or "").strip(),
                   "hor": t.get("hora_atencion"), "tel": t.get("telefono"), "lat": t.get("latitud"), "lng": t.get("longitud"),
                   "aer": bool(t.get("ter_aereo")), "ori": t.get("origen") == 1, "des": t.get("destino") == 1}).fetchone()
            vistos.append(int(t["ter_id"]))
            if r.nueva:
                nuevas.append(t["nombre"])
        cerradas = [f[0] for f in conn.execute(text("""
            UPDATE shalom_agencias SET activo = FALSE WHERE activo AND NOT (ter_id = ANY(:ids)) RETURNING nombre
        """), {"ids": vistos}).fetchall()] if vistos else []
    guardar_terminales(mapa)
    return nuevas, cerradas, len(vistos)


def guardar_terminales(mapa):
    lista = [{"nombre": t.get("nombre"), "lugar": t.get("lugar"), "direccion": t.get("direccion"),
              "zona": t.get("zona"), "provincia": t.get("provincia"), "departamento": t.get("departamento"),
              "aereo": bool(t.get("ter_aereo"))}
             for t in mapa if t.get("destino") == 1 and t.get("nombre")]
    with open(TERMINALES_CACHE, "w") as f:
        json.dump({"t": time.time(), "lista": lista}, f, ensure_ascii=False)
    return lista


def tiene_aereo(nombre, lista=None):
    return any(t["nombre"] == nombre and t.get("aereo") for t in (lista if lista is not None else terminales()))


def sugerir_destinos(sede, lista=None, n=8):
    """[(puntaje, nombre)] de las agencias que mejor coinciden con lo que escribió el cliente."""
    lista = lista if lista is not None else terminales()
    q = _tokens(sede)
    # nombres de lugares (departamento / provincia / distrito) que menciona el cliente: la agencia debe estar ahí
    lugares = set()
    for t in lista:
        for parte in t["nombre"].split(" / ")[:3]:
            lugares.update(_tokens(parte))
    lugares -= {"co"}
    q_lugares = {w for w in q if w in lugares}
    res = []
    for t in lista:
        if q_lugares and not (q_lugares & set(_tokens(t["nombre"]))):
            continue
        partes = t["nombre"].split(" / ")
        nom = set(_tokens(" ".join(partes[1:])))           # provincia / distrito / lugar
        dep = set(_tokens(partes[0])) if partes else set()  # el departamento pesa menos (lo comparten muchas)
        resto = set(_tokens(f"{t.get('lugar') or ''} {t.get('direccion') or ''} {t.get('zona') or ''}"))
        sc = sum(3 if w in nom else (1 if (w in dep or w in resto) else 0) for w in q)
        if sc:
            res.append((sc, t["nombre"]))
    return sorted(res, key=lambda x: (-x[0], x[1]))[:n]


def destino_seguro(sede, lista=None):
    """Nombre de la agencia si hay un ganador claro; None si hay dudas (se elige en el panel).
    Gana sola si saca 2+ puntos de ventaja y alguna palabra de la sede está en el nombre propio de la agencia
    (la última parte, ej. «MAZUKO», «AV VIGIL»), o si es la única que coincide."""
    sug = sugerir_destinos(sede, lista, n=2)
    if not sug:
        return None
    top, nombre = sug[0]
    lugar = set(_tokens(nombre.split(" / ")[-1]))
    q = _tokens(sede)
    en_lugar = any(w in lugar for w in q)
    # si lo que coincide en el nombre propio de la agencia son solo palabras genéricas
    # (ej. «Santa» Margarita ≠ «Santa» Rosa), no se decide sola
    seg = nombre.split(" / ")
    dep_prov = set(_tokens(" ".join(seg[:2])))
    dist_lugar = set(_tokens(" ".join(seg[2:])))
    propias = [w for w in q if w in dist_lugar and w not in dep_prov]
    if propias and len(propias) < 2 and all(w in _GENERICAS for w in propias):
        return None
    if len(sug) == 1:
        return nombre if top >= 3 and en_lugar else None
    if top >= 3 and top - sug[1][0] >= 2 and en_lugar:
        return nombre
    return None


# ==========================================
# Plan (qué se va a registrar) — se usa también en el panel
# ==========================================
def _monto(x):
    x = float(x or 0)
    return f"{x:.0f}" if abs(x - round(x)) < 0.005 else f"{x:.2f}"


def _destino_disponible(conn, nombre):
    """True si la agencia figura como destino activo (o si la lista no está cargada)."""
    try:
        r = conn.execute(text("SELECT activo AND es_destino FROM shalom_agencias WHERE nombre = :n"), {"n": nombre}).fetchone()
        if r is None:
            return not conn.execute(text("SELECT EXISTS (SELECT 1 FROM shalom_agencias)")).scalar()
        return bool(r[0])
    except Exception:
        return True


def plan(conn, id_venta, opciones=None):
    """opciones (desde el panel): {"caja": ..., "cobro": monto o 0, "aereo": bool} — corrigen lo calculado."""
    opciones = opciones or {}
    v, d, items = datos_venta(conn, id_venta)
    problemas = []
    if v["anulado"]:
        problemas.append("la venta está anulada")
    if not str(v["tipo_envio"] or "").lower().startswith("agencia"):
        problemas.append("la venta no es por agencia")
    if not d:
        problemas.append("el cliente no tiene datos de envío")
        d = {}
    if d and "shalom" not in str(d.get("agencia_nombre") or "").lower():
        problemas.append(f"la agencia es «{d.get('agencia_nombre') or '—'}», no Shalom")
    clave = re.sub(r"\D", "", str(v["clave_seguridad"] or ""))
    if len(clave) != 4:
        problemas.append("la venta no tiene clave de 4 dígitos")
    dni = re.sub(r"\D", "", str(d.get("dni_receptor") or ""))
    if len(dni) != 8:
        problemas.append("falta el DNI de quien recibe (8 dígitos)")
    tel = re.sub(r"\D", "", str(d.get("telefono_receptor") or ""))[-9:]
    if len(tel) != 9:
        problemas.append("falta el celular de quien recibe")
    peluca = any("peluca" in (i["macro"] + " " + i["cat"]).lower() for i in items)
    productos = sum(float(i["subtotal"] or 0) for i in items)
    pendiente = float(v["pendiente"] or 0)
    cobro = round(min(pendiente, productos), 2) if pendiente > 0 else 0.0
    nota = str(v.get("nota") or "")
    web_shalom = nota.startswith("Web #") and "shalom" in nota.lower()
    if web_shalom and "contraentrega" not in nota.lower():
        cobro = 0.0       # en la web, Shalom normal/express/aéreo se pagan por adelantado (no es contraentrega)
    aereo_web = web_shalom and "aéreo" in nota.lower()
    habitual = d.get("shalom_destino")
    destino = habitual or destino_seguro(d.get("sede_entrega") or "")
    temporal = None
    if opciones.get("destino"):            # «solo para este envío»: no cambia la agencia habitual del cliente
        temporal = destino = opciones["destino"]
    if not destino:
        problemas.append(f"elige la agencia de destino para «{d.get('sede_entrega') or '—'}»")
    elif not _destino_disponible(conn, destino):
        problemas.append(f"la agencia «{destino.split(' / ')[-1]}» no figura como destino en la última lista de Shalom "
                         "(puede estar desactivada temporalmente): elige otra «solo para este envío»")
    caja = CAJA_PELUCAS if peluca else CAJA_LENTES
    if opciones.get("caja") in CAJAS:
        caja = opciones["caja"]
    if "cobro" in opciones:
        cobro = round(max(float(opciones["cobro"] or 0), 0), 2)
    aereo = bool(opciones["aereo"]) if "aereo" in opciones else aereo_web
    if aereo and destino and not tiene_aereo(destino):
        problemas.append("esa agencia no tiene envío aéreo")
    return {
        "id_venta": v["id_venta"], "id_cliente": v["id_cliente"], "id_direccion": d.get("id_direccion"),
        "cliente": v["nombre_corto"], "receptor": (d.get("nombre_receptor") or v["nombre_corto"] or "").strip(),
        "dni": dni, "telefono": tel, "clave": clave, "sede": d.get("sede_entrega"), "destino": destino,
        "caja": caja, "caja_sugerida": CAJA_PELUCAS if peluca else CAJA_LENTES,
        "declara": DECLARA_PELUCAS if peluca else DECLARA_LENTES,
        "cobro": cobro, "contraentrega_venta": pendiente > 0 and cobro > 0, "productos": round(productos, 2),
        "aereo_web": aereo_web,
        "origen": opciones.get("origen") or ORIGEN,
        "destino_confirmado": bool(habitual),
        "destino_habitual": habitual, "destino_temporal": temporal,
        "destino_auto": bool(d.get("shalom_destino_auto")),
        "aereo": aereo, "destino_final": (destino + SUFIJO_AEREO) if (destino and aereo) else destino,
        "problemas": problemas,
    }


# ==========================================
# Navegador
# ==========================================
def _iniciales_ok(enmascarado, nombre_panel):
    """'VIC**********' coincide si alguna palabra del nombre del panel empieza igual."""
    pref = _norm(enmascarado.split("*")[0]).strip()
    return bool(pref) and any(w.startswith(pref) for w in _norm(nombre_panel).split())


class Shalom:
    def __init__(self, pw):
        self.browser = pw.chromium.launch()
        kw = dict(viewport={"width": 1366, "height": 900}, user_agent=USER_AGENT, locale="es-PE",
                  accept_downloads=True)
        if os.path.exists(ESTADO_SESION):
            kw["storage_state"] = ESTADO_SESION
        self.ctx = self.browser.new_context(**kw)
        self.ctx.set_default_timeout(45000)
        self.p = self.ctx.new_page()
        self.respuestas = {}
        self.p.on("response", self._resp)

    def _resp(self, r):
        if "/api/v1/" in r.url and ("recipients/search" in r.url or "envia_ya/terminals" in r.url):
            try:
                self.respuestas[r.url.split("/api/v1/")[1].split("?")[0]] = r.json()
            except Exception:
                pass

    def foto(self, nombre):
        try:
            os.makedirs(CAPTURAS, exist_ok=True)
            self.p.screenshot(path=os.path.join(CAPTURAS, f"{datetime.now():%Y%m%d_%H%M%S}_{nombre}.png"), full_page=True)
        except Exception:
            pass

    def cerrar(self):
        try:
            self.ctx.storage_state(path=ESTADO_SESION)
            os.chmod(ESTADO_SESION, 0o600)
        except Exception:
            pass
        try:
            self.browser.close()
        except Exception:
            pass

    def _popup(self):
        x = self.p.locator(".loyalty-popup-overlay .popup-close")
        if x.count() and x.first.is_visible():
            x.first.click()
            self.p.wait_for_timeout(600)

    def entrar(self):
        p = self.p
        p.goto(f"{URL}/home", timeout=90000)
        p.wait_for_timeout(3000)
        if "login" in p.url:
            usuario, clave = os.getenv("SHALOM_USER"), os.getenv("SHALOM_PASSWORD")
            if not (usuario and clave):
                raise RuntimeError("faltan SHALOM_USER / SHALOM_PASSWORD en el .env")
            p.fill("input[name=email]", usuario)
            p.fill("#passwordLogin", clave)
            p.check("#remember")
            p.get_by_role("button", name="Iniciar sesión").click()
            p.wait_for_timeout(8000)
            if "login" in p.url:
                self.foto("error_login")
                raise RuntimeError("Shalom no aceptó el inicio de sesión")
            self.ctx.storage_state(path=ESTADO_SESION)
            os.chmod(ESTADO_SESION, 0o600)
        self._popup()

    # ---- ayudantes del formulario ----
    def continuar(self, espera=3000):
        self.p.get_by_role("button", name="Continuar").click()
        self.p.wait_for_timeout(espera)

    def _combo(self, placeholder):
        return self.p.locator(".multiselect:visible").filter(has=self.p.locator(f"input[placeholder='{placeholder}']"))

    def elegir(self, placeholder, nombre):
        esp = lambda t: re.sub(r"\s+", " ", t or "").strip()
        # el buscador de Shalom compara texto literal (y algunos nombres tienen dobles espacios):
        # se busca por la palabra más larga del final del nombre y luego se elige la opción exacta
        base = nombre[:-len(SUFIJO_AEREO)] if nombre.endswith(SUFIJO_AEREO) else nombre
        busqueda = max(re.findall(r"[^\s/.,()-]+", base.split(" / ")[-1]) or [base], key=len)
        self._combo(placeholder).click()
        self.p.wait_for_timeout(700)
        self.p.keyboard.type(busqueda, delay=40)
        self.p.wait_for_timeout(1500)
        ops = self.p.locator(".multiselect__option:visible")
        textos = [esp(t) for t in ops.all_inner_texts()]
        if esp(nombre) not in textos:
            raise Revisar(f"Shalom no muestra la agencia «{nombre}» (puede estar desactivada temporalmente). "
                          "Cámbiala en el botón marcando «solo para este envío» y avísale al cliente")
        ops.nth(textos.index(esp(nombre))).click()
        self.p.wait_for_timeout(1500)

    def elegir_caja(self, titulo):
        for _ in range(10):
            centro = self.p.evaluate("""() => { const v=document.querySelector('.flicking-viewport').getBoundingClientRect();
                const cx=v.x+v.width/2; let best=null,d=1e9;
                for (const e of document.querySelectorAll('.flicking-camera > *')) { const r=e.getBoundingClientRect();
                  const dd=Math.abs(r.x+r.width/2-cx); if(dd<d){d=dd;best=(e.innerText||'').split('\\n')[0].trim();} }
                return best; }""")
            if centro == titulo:
                return
            bb = self.p.locator(".flicking-arrow-next").bounding_box()
            self.p.mouse.click(bb["x"] + bb["width"] / 2, bb["y"] + bb["height"] / 2)
            self.p.wait_for_timeout(900)
        raise Revisar(f"no encontré la caja «{titulo}»")

    def _interruptor(self, id_input):
        self.p.locator(f"label[for={id_input}]").click()
        self.p.wait_for_timeout(1200)

    # ---- registro completo ----
    def registrar(self, pl, simular=False):
        p = self.p
        p.goto(f"{URL}/registroindividual", timeout=90000)
        p.wait_for_timeout(4000)
        self._popup()
        if "envia_ya/terminals" in self.respuestas:
            try:
                guardar_agencias(self.respuestas["envia_ya/terminals"].get("Map", []))
            except Exception as e:
                print(f"[shalom] no se pudo actualizar la lista de agencias: {e}")

        # 2. caja
        self.elegir_caja(pl["caja"])
        self.continuar()
        # 3. origen / destino
        self.elegir("Origen", pl["origen"])
        self.elegir("Destino", pl["destino_final"])
        self.foto(f"venta_{pl['id_venta']}_destino")
        cuerpo = p.locator("body").inner_text()
        if pl["caja"] + " (" not in cuerpo:
            raise Revisar(f"la estimación no muestra «{pl['caja']}»")
        self.continuar()
        # 4. sin sobreprotegido (viene marcado) y sin comprobante (se deja vacío)
        if not p.locator("#not_guarantee").is_checked():
            self._interruptor("not_guarantee")
        self.continuar(4000)
        # 5. destinatario
        self.respuestas.pop("service-orders/recipients/search", None)
        dni = p.get_by_placeholder("DNI").last
        dni.click()
        dni.type(pl["dni"], delay=50)
        p.keyboard.press("Tab")
        for _ in range(20):
            if "service-orders/recipients/search" in self.respuestas:
                break
            p.wait_for_timeout(500)
        res = self.respuestas.get("service-orders/recipients/search") or {}
        encontrado = (res.get("data") or {}).get("data") if res.get("success") else None
        if encontrado:
            nombre_ok = sum(_iniciales_ok(encontrado.get(k) or "", pl["receptor"])
                            for k in ("first_name_masked", "last_name_masked", "surname_masked"))
            # se corrobora por el nombre; el celular registrado en Shalom puede ser otro y no importa
            necesarias = min(2, len(_norm(pl["receptor"]).split()) or 1)
            if nombre_ok < necesarias and nombre_ok >= 1 and not (encontrado.get("last_name_masked") or "").strip() \
                    and not (encontrado.get("surname_masked") or "").strip():
                # a veces el destinatario quedó registrado con el nombre completo en «Nombre» y sin apellidos
                # (ej. OLG************************** = «OLGA ESPERANZA ROQUE ARGOMEDO», 29 caracteres):
                # se acepta si el largo de la máscara coincide con el nombre del panel o con el de SUNAT
                largo = len((encontrado.get("first_name_masked") or "").strip())
                candidatos = [pl["receptor"]]
                if largo != len(" ".join(str(pl["receptor"]).split())):
                    try:
                        oficial = self._consultar_sunat(pl["dni"])
                        from boletas_sunat import nombre_parecido
                        if oficial and nombre_parecido(pl["receptor"], oficial):
                            candidatos.append(oficial)
                    except Exception as e:
                        print(f"[shalom] no se pudo consultar SUNAT: {e}")
                if any(largo == len(" ".join(str(c).split())) and _iniciales_ok(encontrado.get("first_name_masked"), c)
                       for c in candidatos):
                    nombre_ok = necesarias
            if nombre_ok < necesarias:
                raise Revisar(f"el DNI {pl['dni']} en Shalom es «{encontrado.get('first_name_masked')} "
                              f"{encontrado.get('last_name_masked')}» y no parece «{pl['receptor']}»")
            detalle_dest = (f"destinatario ya registrado en Shalom ({encontrado.get('first_name_masked')} "
                            f"{encontrado.get('last_name_masked')})")
        else:
            nombres, paterno, materno = self._nombre_sunat(pl)
            p.get_by_placeholder("Nombre").first.fill(nombres)
            p.get_by_placeholder("Apellido paterno").first.fill(paterno)
            p.get_by_placeholder("Apellido materno").first.fill(materno)
            p.get_by_placeholder("Celular").first.fill(pl["telefono"])
            p.wait_for_timeout(500)
            detalle_dest = f"destinatario nuevo: {nombres} {paterno} {materno} (nombre según SUNAT)"
        self.continuar(4000)
        # 6. cobro seguro
        if pl["cobro"] > 0:
            if not p.locator("#is_collection_service").is_checked():
                self._interruptor("is_collection_service")
            campo = p.locator("text=Ingrese el costo de su mercadería").locator("visible=true").first.locator("xpath=following::input[1]")
            campo.fill(_monto(pl["cobro"]))
            p.wait_for_timeout(600)
            if campo.input_value().strip() not in (_monto(pl["cobro"]), f"{pl['cobro']:.2f}"):
                raise Revisar(f"el monto del cobro seguro quedó «{campo.input_value()}»")
        elif p.locator("#is_collection_service").is_checked():
            self._interruptor("not_collection_service")
        self.foto(f"venta_{pl['id_venta']}_cobro")
        self.continuar(4000)
        # 7. declaración jurada y clave
        p.select_option("#declaracion_jurada_tipo", label=pl["declara"])
        p.wait_for_timeout(600)
        for dig in pl["clave"]:
            p.locator("button:visible").filter(has_text=re.compile(f"^{dig}$")).first.click()
            p.wait_for_timeout(250)
        # el ojo revela los dígitos: así se comprueba que la clave quedó exactamente igual a la de la venta
        p.locator(".input-key .fa-eye-slash, .input-key .fa-eye").first.click()
        p.wait_for_timeout(400)
        valores = [re.sub(r"\s", "", p.locator(".input-key-value").first.inner_text())]
        if pl["clave"] not in valores:
            raise Revisar(f"la clave no quedó bien en Shalom (se esperaba {pl['clave']}, campos: {valores})")
        self.foto(f"venta_{pl['id_venta']}_antes_de_registrar")
        if simular:
            return {"simulado": True, "detalle": detalle_dest}
        self.continuar(6000)
        # 8. resultado
        cuerpo = p.locator("body").inner_text()
        m = re.search(r"N° de registro:\s*([A-Z0-9]+)\s*-\s*(\d+)", cuerpo)
        self.foto(f"venta_{pl['id_venta']}_registrado")
        if not m:
            raise RuntimeError("Shalom no mostró el N° de registro (revisar en Envíos pendientes)")
        registro, nro = f"{m.group(1)} - {m.group(2)}", m.group(2)
        rotulo_ok = False
        try:
            with p.expect_download(timeout=40000) as dl:
                p.get_by_role("button", name="Descargar rótulo").first.click()
            ruta = dl.value.path()
            rotulo_ok = bool(ruta and os.path.getsize(ruta) > 5000)
        except Exception:
            pass
        codigo, monto = self.codigo_de(nro)
        return {"registro": registro, "nro_orden": nro, "codigo": codigo, "monto_envio": monto,
                "rotulo_ok": rotulo_ok, "detalle": detalle_dest}

    def codigo_de(self, nro):
        """(código, monto a pagar del envío) leídos de Operaciones → Envíos pendientes. Ej. ('7WDH', 8.0)."""
        p = self.p
        try:
            p.goto(f"{URL}/enviospendientes/list", timeout=90000)
            p.wait_for_timeout(5000)
            cuerpo = p.locator("body").inner_text()
            m = re.search(rf"{nro}\s*\n?\s*Cód:\s*([A-Z0-9]+)(.*?)S/\s*([0-9]+(?:[.,][0-9]+)?)", cuerpo, re.S)
            if not m:
                return None, None
            return m.group(1), float(m.group(3).replace(",", "."))
        except Exception:
            return None, None

    def _consultar_sunat(self, dni):
        """Nombre oficial del DNI según SUNAT («NOMBRES PATERNO MATERNO») o None."""
        sys.path.insert(0, os.path.join(_raiz, "recurrente"))
        from boletas_sunat import Sunat
        s = Sunat(self._pw, capturas=False)
        try:
            s.entrar()
            return s.consultar_dni(dni)
        finally:
            s.cerrar()

    def _nombre_sunat(self, pl):
        """(nombres, apellido paterno, apellido materno) del DNI según SUNAT."""
        from boletas_sunat import nombre_parecido
        oficial = self._consultar_sunat(pl["dni"])
        if not oficial:
            raise Revisar(f"el DNI {pl['dni']} no está en Shalom ni SUNAT devolvió su nombre")
        if not nombre_parecido(pl["receptor"], oficial):
            raise Revisar(f"el DNI {pl['dni']} es de «{oficial}» según SUNAT y no parece «{pl['receptor']}»")
        # SUNAT lo entrega como «NOMBRES APELLIDO_PATERNO APELLIDO_MATERNO» (ej. HENRY JHOEL VARGAS CALLE)
        partes = oficial.split()
        particulas = {"DE", "DEL", "LA", "LAS", "LOS", "Y", "SAN", "SANTA", "VDA", "VDA."}
        if len(partes) < 3 or particulas & {x.upper() for x in partes[1:]}:
            raise Revisar(f"no pude separar con seguridad nombres y apellidos de «{oficial}» (regístralo a mano)")
        return " ".join(partes[:-2]).title(), partes[-2].title(), partes[-1].title()


# ==========================================
# Proceso
# ==========================================
def registrar_venta(id_venta, simular=False, opciones=None):
    asegurar_tablas()
    with engine.connect() as conn:
        ya = conn.execute(text("SELECT registro FROM shalom_registros WHERE id_venta = :v AND estado = 'registrado'"),
                          {"v": id_venta}).scalar()
        pl = plan(conn, id_venta, opciones)
    if ya and not simular:
        return {"estado": "registrado", "detalle": f"ya estaba registrada ({ya})"}
    with engine.begin() as conn:
        id_reg = conn.execute(text("""INSERT INTO shalom_registros (id_venta, estado, destino, caja, cobro, aereo, origen)
                                      VALUES (:v, 'en_proceso', :d, :c, :m, :a, :o) RETURNING id"""),
                              {"v": id_venta, "d": pl["destino_final"], "c": pl["caja"], "m": pl["cobro"],
                               "a": pl["aereo"], "o": pl["origen"]}).scalar()

    def fin(estado, detalle, **campos):
        with engine.begin() as conn:
            conn.execute(text("""UPDATE shalom_registros SET estado = :e, detalle = :det, nro_orden = :n, codigo = :c,
                                 registro = :r, monto_envio = :me, actualizado = NOW() WHERE id = :i"""),
                         {"e": estado, "det": detalle, "n": campos.get("nro_orden"), "c": campos.get("codigo"),
                          "r": campos.get("registro"), "me": campos.get("monto_envio"), "i": id_reg})
            conn.execute(text("UPDATE sync_estado SET version = version + 1 WHERE id = 1"))
        print(f"[shalom] venta {id_venta}: {estado} · {detalle}")
        if estado in ("revisar", "error") and not simular:
            # todo problema se informa en el grupo «Seguimiento shalom» (ahí también se puede pedir que lo reintente)
            try:
                import guias_shalom
                with engine.connect() as conn:
                    gid = guias_shalom.grupo_guias(conn)
                if gid:
                    guias_shalom.avisar_grupo(gid, (
                        f"⚠️ No pude registrar en Shalom la venta {id_venta} ({pl.get('cliente') or '?'} → "
                        f"{str(pl.get('destino_final') or '?').split(' / ')[-1]})\n"
                        f"Motivo: {detalle}\n"
                        f"Corrígelo y pide «reintentar registro venta {id_venta}», o regístralo a mano."))
            except Exception as e:
                print(f"[shalom] no se pudo avisar el problema en el grupo: {e}")
        return {"estado": estado, "detalle": detalle, **campos}

    if pl["problemas"]:
        return fin("revisar", "; ".join(pl["problemas"]))

    if os.path.isdir(LIBS_EXTRA):
        os.environ["LD_LIBRARY_PATH"] = LIBS_EXTRA + (":" + os.environ["LD_LIBRARY_PATH"] if os.environ.get("LD_LIBRARY_PATH") else "")
    from playwright.sync_api import sync_playwright
    with open(LOCK, "w") as candado:
        fcntl.flock(candado, fcntl.LOCK_EX)       # un solo navegador en Shalom a la vez
        with sync_playwright() as pw:
            s = Shalom(pw)
            s._pw = pw
            try:
                s.entrar()
                r = s.registrar(pl, simular=simular)
            except Revisar as e:
                s.foto(f"venta_{id_venta}_revisar")
                return fin("revisar", str(e))
            except Exception as e:
                s.foto(f"venta_{id_venta}_error")
                return fin("error", f"{type(e).__name__}: {str(e).splitlines()[0][:300]}")
            finally:
                s.cerrar()
    if r.get("simulado"):
        return fin("simulado", "llegó hasta antes de registrar · " + r["detalle"])
    cobro = f" · cobro seguro S/{_monto(pl['cobro'])}" if pl["cobro"] > 0 else ""
    pagar = f" · envío a pagar S/{r['monto_envio']:.2f}" if r.get("monto_envio") is not None else ""
    detalle = (f"{r['registro']} · código {r.get('codigo') or '?'} · {pl['caja']} → {pl['destino_final']}{pagar}{cobro} · {r['detalle']}"
               + ("" if r["rotulo_ok"] else " · ⚠️ no se pudo comprobar la descarga del rótulo"))
    if pl.get("id_direccion") and not pl.get("destino_temporal"):
        with engine.begin() as conn:     # la agencia elegida queda recordada para el cliente
            conn.execute(text("UPDATE direcciones SET shalom_destino = :d WHERE id_direccion = :i"),
                         {"d": pl["destino"], "i": pl["id_direccion"]})
    aviso = (f"📦 Registrado en Shalom: {pl['cliente']} → {pl['destino_final'].split(' / ')[-1]}\n"
             + (f"Origen: {pl['origen'].split(' / ')[-1]}\n" if pl["origen"] != ORIGEN else "")
             + (f"⚠️ Agencia solo para este envío (la habitual es {str(pl.get('destino_habitual') or '—').split(' / ')[-1]}): avísale al cliente\n"
                if pl.get("destino_temporal") else "")
             + f"N° orden {r['nro_orden']} · código {r.get('codigo') or '?'} · {pl['caja'].replace('Caja Paquete ', 'Paquete ')}\n"
             f"💵 Envío a pagar: {'S/' + format(r['monto_envio'], '.2f') if r.get('monto_envio') is not None else '¿? (revisa en Shalom)'}"
             + (f"\n💰 Cobro seguro: S/{_monto(pl['cobro'])}" if pl["cobro"] > 0 else "")
             + f"\n🔐 Clave {pl['clave']}" + ("" if r["rotulo_ok"] else "\n⚠️ No pude comprobar la descarga del rótulo"))
    try:
        import guias_shalom
        with engine.connect() as conn:
            gid = guias_shalom.grupo_guias(conn)
        if gid:
            guias_shalom.avisar_grupo(gid, aviso)
    except Exception as e:
        print(f"[shalom] no se pudo avisar en el grupo: {e}")
    return fin("registrado", detalle, nro_orden=r["nro_orden"], codigo=r.get("codigo"), registro=r["registro"],
               monto_envio=r.get("monto_envio"))


def publicar_agencias_web():
    """Publica en kmlentes.pe la lista de agencias Shalom de destino (la usa el checkout para elegir la agencia)."""
    import requests
    with engine.connect() as conn:
        filas = conn.execute(text("""
            SELECT ter_id, departamento, provincia, distrito, lugar, direccion, horario, aereo, nombre
            FROM shalom_agencias WHERE activo AND es_destino ORDER BY departamento, provincia, distrito, lugar
        """)).mappings().fetchall()
    lim = lambda x: " ".join(str(x or "").split())
    agencias = [{"i": f["ter_id"], "d": lim(f["departamento"]), "p": lim(f["provincia"]), "t": lim(f["distrito"]),
                 "l": lim(f["lugar"]), "a": lim(f["direccion"]).title().replace(" De ", " de ").replace(" Del ", " del ")
                 .replace(" La ", " la ").replace(" Y ", " y "), "h": lim(f["horario"]), "x": 1 if f["aereo"] else 0,
                 "n": f["nombre"]} for f in filas]
    r = requests.post(f"{os.getenv('WOO_URL', 'https://kmlentes.pe').rstrip('/')}/wp-json/km/v1/agencias-shalom",
                      json={"agencias": agencias}, auth=(os.getenv("WP_USER"), os.getenv("WP_APP_PASSWORD")), timeout=90)
    r.raise_for_status()
    print(f"[shalom] agencias publicadas en la web: {r.json()}")
    return r.json()


def actualizar_agencias():
    """Vuelve a leer todas las agencias de Shalom (cron mensual). Avisa en el grupo si hay cambios que importen."""
    asegurar_tablas()
    if os.path.isdir(LIBS_EXTRA):
        os.environ["LD_LIBRARY_PATH"] = LIBS_EXTRA + (":" + os.environ["LD_LIBRARY_PATH"] if os.environ.get("LD_LIBRARY_PATH") else "")
    from playwright.sync_api import sync_playwright
    with open(LOCK, "w") as candado:
        fcntl.flock(candado, fcntl.LOCK_EX)
        with sync_playwright() as pw:
            s = Shalom(pw)
            try:
                s.entrar()
                s.p.goto(f"{URL}/registroindividual", timeout=90000)
                for _ in range(30):
                    if "envia_ya/terminals" in s.respuestas:
                        break
                    s.p.wait_for_timeout(1000)
                mapa = (s.respuestas.get("envia_ya/terminals") or {}).get("Map") or []
            finally:
                s.cerrar()
    if len(mapa) < 100:      # respuesta incompleta: no se toca la lista para no «cerrar» agencias por error
        raise RuntimeError(f"Shalom devolvió solo {len(mapa)} agencias; no se actualizó la lista")
    nuevas, cerradas, total = guardar_agencias(mapa)
    try:
        publicar_agencias_web()
    except Exception as e:
        print(f"[shalom] no se pudo publicar la lista en la web: {e}")
    with engine.connect() as conn:
        afectados = conn.execute(text("""
            SELECT c.nombre_corto, d.shalom_destino FROM direcciones d JOIN clientes c ON c.id_cliente = d.id_cliente
            WHERE d.activo AND d.shalom_destino = ANY(:n)
        """), {"n": cerradas}).fetchall() if cerradas else []
    resumen = f"🏢 Agencias Shalom actualizadas: {total} en total · {len(nuevas)} nuevas · {len(cerradas)} ya no aparecen"
    print(resumen)
    for n in nuevas:
        print("   + nueva:", n)
    for n in cerradas:
        print("   - ya no aparece:", n)
    if cerradas:
        try:
            import guias_shalom
            with engine.connect() as conn:
                gid = guias_shalom.grupo_guias(conn)
            detalle = "\n".join(f"• {n.split(' / ')[-1]} ({n.split(' / ')[0]})" for n in cerradas[:15])
            clientes = ("\n\nClientes con esa agencia guardada: " + ", ".join(sorted({a[0] for a in afectados}))) if afectados else ""
            if gid:
                guias_shalom.avisar_grupo(gid, f"{resumen}\n\nYa no aparecen:\n{detalle}{clientes}")
        except Exception as e:
            print(f"[shalom] no se pudo avisar: {e}")
    return nuevas, cerradas, total


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--venta", type=int)
    ap.add_argument("--ventas", help="varias ventas separadas por comas, una tras otra")
    ap.add_argument("--opciones", help='JSON {"id_venta": {"caja": ..., "cobro": ..., "aereo": ...}} (lo manda el panel)')
    ap.add_argument("--simular", action="store_true")
    ap.add_argument("--plan", type=int)
    ap.add_argument("--actualizar-agencias", action="store_true", help="relee todas las agencias de Shalom (cron mensual)")
    ap.add_argument("--publicar-web", action="store_true", help="publica la lista de agencias en kmlentes.pe")
    a = ap.parse_args()
    asegurar_tablas()
    if a.actualizar_agencias:
        actualizar_agencias()
    elif a.publicar_web:
        publicar_agencias_web()
    elif a.plan:
        with engine.connect() as conn:
            print(json.dumps(plan(conn, a.plan), ensure_ascii=False, indent=2, default=str))
    elif a.venta or a.ventas:
        ids = [a.venta] if a.venta else [int(x) for x in a.ventas.split(",") if x.strip()]
        opciones = json.loads(a.opciones) if a.opciones else {}
        for vid in ids:
            print(json.dumps(registrar_venta(vid, simular=a.simular, opciones=opciones.get(str(vid))),
                             ensure_ascii=False, default=str), flush=True)
    else:
        ap.print_help()
