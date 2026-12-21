"""
facturas_compra.py — Registro de facturas de compra (las que emiten los proveedores a KM Lentes).

Fuentes:
  1. Correo Gmail (GMAIL_USER + GMAIL_APP_PASSWORD en .env, por IMAP y solo lectura): correos con adjuntos
     PDF, XML o ZIP desde la fecha del ajuste facturas_correo_desde. El XML (formato UBL de SUNAT) se lee
     directo, sin IA; los PDF sin XML los lee Claude Haiku. Lo que no es factura se ignora.
  2. Grupo de WhatsApp «SUNAT»: cualquier foto o PDF que se mande al grupo. Haiku lo lee; si es una factura
     se registra y se confirma en el grupo (si no es factura, no se responde).

Cada factura:
  - se guarda en el Synology: /volume1/Neko/Panel-Control/Facturas/AAAA/MM/
        AAAA-MM-DD_RUC_SERIE-NUMERO_PROVEEDOR.pdf (y .xml / .jpg si los hay)
  - se anota en la tabla facturas_compra (panel: Compras → 🧾 Facturas de compra)
  - se regenera el índice Facturas/registro_facturas.xlsx (detalle + totales por mes)
  - si ya estaba registrada (mismo RUC + serie-número) no se duplica: solo se agrega el archivo que faltaba.
  - si no se puede leer bien o está a nombre de otro RUC queda «revisar» y se avisa en el grupo SUNAT.

Uso:
    python facturas_compra.py --whatsapp          # fotos/PDF nuevos del grupo SUNAT (cron cada minuto)
    python facturas_compra.py --correo            # correos nuevos (cron cada 15 min)
    python facturas_compra.py --correo --simular  # muestra qué correos tomaría, sin registrar nada
    python facturas_compra.py --leer ARCHIVO      # prueba la lectura de un archivo (PDF, XML, foto o ZIP)
    python facturas_compra.py --indice            # vuelve a generar el Excel del Synology
"""
import argparse
import email
import email.header
import email.utils
import fcntl
import hashlib
import imaplib
import io
import json
import os
import re
import shlex
import subprocess
import sys
import tempfile
import unicodedata
import zipfile
from datetime import date, datetime, timedelta
from decimal import Decimal, InvalidOperation
from xml.etree import ElementTree as ET

from dotenv import load_dotenv
from sqlalchemy import text

RAIZ = os.path.dirname(os.path.abspath(__file__))
load_dotenv(os.path.join(RAIZ, ".env"))
from dotenv import dotenv_values  # noqa: E402

from database import engine  # noqa: E402

CLAUDE = os.path.expanduser("~/.local/bin/claude")
MODELO = "haiku"
GRUPO_SUNAT = "120363430458650002@g.us"
ALERTA_TEL = "51986203398"                 # respaldo si el grupo no recibe el aviso
NAS_SSH = os.getenv("NAS_SSH", "synology-respaldo")
NAS_FACTURAS = os.getenv("NAS_FACTURAS", "/volume1/Neko/Panel-Control/Facturas")
MI_RUC = (dotenv_values(os.path.join(RAIZ, ".env")).get("SUNAT.RUC") or "").strip()
LOCK = os.path.expanduser("~/.facturas_compra.lock")
MAX_ARCHIVO = 20 * 1024 * 1024
MESES = ["Enero", "Febrero", "Marzo", "Abril", "Mayo", "Junio", "Julio", "Agosto", "Septiembre", "Octubre",
         "Noviembre", "Diciembre"]
TIPOS = {"01": "Factura", "03": "Boleta", "07": "Nota de crédito", "08": "Nota de débito"}

PROMPT = """Lee el archivo {ruta}. Debe ser el documento de una COMPRA de un negocio peruano: un comprobante de pago
(factura, boleta, nota de crédito/débito, ticket, recibo) o, si la compra no tuvo comprobante, otra prueba de la compra
con proveedor y monto (nota de venta, recibo simple, constancia de pago/Yape/transferencia a un proveedor).
Si NO documenta una compra (cotización, guía de remisión, estado de cuenta, publicidad, captura de un chat, foto de un
producto, etc.) responde solo {{"es_comprobante": false, "que_es": "..."}}.
Si la documenta, responde SOLO un JSON (sin texto adicional):
{{"es_comprobante": true, "tipo": "Factura" | "Boleta" | "Nota de crédito" | "Nota de débito" | "Ticket" | "Recibo" | "Nota de venta" | "Pago sin comprobante" | "Otro",
 "serie_numero": "F001-00001234", "fecha_emision": "AAAA-MM-DD",
 "ruc_emisor": "11 dígitos", "razon_social_emisor": "...",
 "ruc_receptor": "11 dígitos u otro documento del cliente", "nombre_receptor": "...",
 "moneda": "PEN" | "USD", "subtotal": número o null, "igv": número o null, "total": número,
 "descripcion": "resumen corto de lo comprado (máx. 80 caracteres)"}}
- serie_numero: tal como figura (serie, guion y número).
- Montos como números (sin "S/" ni comas de miles). subtotal = op. gravada / valor de venta; igv = IGV total.
- Si un dato no se lee con seguridad pon null (no adivines).{nota}"""


# ==========================================
# Tablas y ajustes
# ==========================================
def asegurar_tablas():
    with engine.begin() as c:
        c.execute(text("""
            CREATE TABLE IF NOT EXISTS facturas_compra (
                id SERIAL PRIMARY KEY,
                tipo TEXT, serie_numero TEXT, fecha_emision DATE,
                ruc_emisor TEXT, razon_social TEXT, ruc_receptor TEXT,
                moneda TEXT, subtotal NUMERIC(12,2), igv NUMERIC(12,2), total NUMERIC(12,2),
                descripcion TEXT,
                origen TEXT,                    -- correo | whatsapp
                origen_detalle TEXT,            -- asunto/remitente del correo o texto del mensaje
                estado TEXT DEFAULT 'registrada',   -- registrada | revisar
                motivo TEXT,
                datos JSONB,
                creado TIMESTAMP DEFAULT (NOW() - INTERVAL '5 hours'))"""))
        c.execute(text("ALTER TABLE facturas_compra ADD COLUMN IF NOT EXISTS sustento BOOLEAN DEFAULT TRUE"))
        c.execute(text("ALTER TABLE facturas_compra ADD COLUMN IF NOT EXISTS ref_externa TEXT"))
        c.execute(text("ALTER TABLE facturas_compra ADD COLUMN IF NOT EXISTS total_pen NUMERIC(12,2)"))
        c.execute(text("ALTER TABLE facturas_compra ADD COLUMN IF NOT EXISTS tipo_cambio NUMERIC(8,4)"))
        c.execute(text("ALTER TABLE facturas_compra ADD COLUMN IF NOT EXISTS id_relacionada INTEGER"))
        c.execute(text("UPDATE facturas_compra SET total_pen = total WHERE total_pen IS NULL AND moneda = 'PEN'"))
        c.execute(text("CREATE UNIQUE INDEX IF NOT EXISTS ux_facturas_compra_ref ON facturas_compra (ref_externa) WHERE ref_externa IS NOT NULL"))
        c.execute(text("""CREATE TABLE IF NOT EXISTS tipo_cambio_sunat (
                              fecha DATE PRIMARY KEY, compra NUMERIC(8,4), venta NUMERIC(8,4), fuente TEXT)"""))
        c.execute(text("""CREATE UNIQUE INDEX IF NOT EXISTS ux_facturas_compra_doc
                          ON facturas_compra (ruc_emisor, serie_numero) WHERE ruc_emisor IS NOT NULL AND serie_numero IS NOT NULL"""))
        c.execute(text("""
            CREATE TABLE IF NOT EXISTS facturas_compra_archivos (
                id SERIAL PRIMARY KEY,
                id_factura INTEGER REFERENCES facturas_compra(id) ON DELETE CASCADE,
                sha256 TEXT UNIQUE, nombre_original TEXT, extension TEXT, ruta_nas TEXT, bytes INTEGER,
                creado TIMESTAMP DEFAULT (NOW() - INTERVAL '5 hours'))"""))
        # lo que ya se miró (correos y mensajes), sea factura o no, para no volver a leerlo
        c.execute(text("""
            CREATE TABLE IF NOT EXISTS facturas_compra_vistos (
                origen TEXT, ref TEXT, fecha TIMESTAMP DEFAULT (NOW() - INTERVAL '5 hours'),
                resultado TEXT, PRIMARY KEY (origen, ref))"""))
        c.execute(text("CREATE TABLE IF NOT EXISTS ajustes (clave TEXT PRIMARY KEY, valor TEXT)"))
        ahora = datetime.now().isoformat(timespec="seconds")
        for k, v in (("facturas_wsp_desde", ahora), ("facturas_correo_desde", date.today().replace(day=1).isoformat()),
                     ("facturas_correo2_desde", "2026-12-01"), ("compras_preguntar_desde_soles", "20")):
            c.execute(text("INSERT INTO ajustes (clave, valor) VALUES (:k, :v) ON CONFLICT (clave) DO NOTHING"),
                      {"k": k, "v": v})


def ajuste(clave):
    with engine.connect() as c:
        return c.execute(text("SELECT valor FROM ajustes WHERE clave = :k"), {"k": clave}).scalar()


def ya_visto(origen, ref):
    with engine.connect() as c:
        return bool(c.execute(text("SELECT 1 FROM facturas_compra_vistos WHERE origen = :o AND ref = :r"),
                              {"o": origen, "r": ref}).scalar())


def marcar_visto(origen, ref, resultado):
    with engine.begin() as c:
        c.execute(text("""INSERT INTO facturas_compra_vistos (origen, ref, resultado) VALUES (:o, :r, :t)
                          ON CONFLICT (origen, ref) DO UPDATE SET resultado = EXCLUDED.resultado"""),
                  {"o": origen, "r": ref, "t": (resultado or "")[:500]})


# ==========================================
# Utilidades
# ==========================================
def sha(b):
    return hashlib.sha256(b).hexdigest()


def extension(nombre, datos):
    if datos[:4] == b"%PDF":
        return "pdf"
    if datos[:3] == b"\xff\xd8\xff":
        return "jpg"
    if datos[:8] == b"\x89PNG\r\n\x1a\n":
        return "png"
    if datos[:4] == b"RIFF" and datos[8:12] == b"WEBP":
        return "webp"
    if datos[:4] == b"PK\x03\x04":
        return "zip"
    if datos.lstrip()[:5] in (b"<?xml", b"<Invo", b"<Cred", b"<Debi") or (nombre or "").lower().endswith(".xml"):
        return "xml"
    e = os.path.splitext(nombre or "")[1].lower().lstrip(".")
    return e or "bin"


def slug(s, largo=40):
    s = unicodedata.normalize("NFKD", str(s or "")).encode("ascii", "ignore").decode()
    s = re.sub(r"[^A-Za-z0-9]+", "-", s).strip("-").upper()
    return s[:largo].strip("-") or "SIN-NOMBRE"


def num(v):
    if v is None or v == "":
        return None
    try:
        return Decimal(str(v).replace(",", "").replace("S/", "").strip()).quantize(Decimal("0.01"))
    except (InvalidOperation, ValueError):
        return None


def limpiar_datos(d):
    """Normaliza lo leído (de XML o de Haiku)."""
    d = dict(d)
    d["ruc_emisor"] = re.sub(r"\D", "", str(d.get("ruc_emisor") or "")) or None
    d["ruc_receptor"] = re.sub(r"\D", "", str(d.get("ruc_receptor") or "")) or None
    sn = re.sub(r"\s+", "", str(d.get("serie_numero") or "")).upper()
    # formato serie-número solo para comprobantes (F001-123, B001-45, E001-9); los pedidos (8216734425791266) quedan igual
    m = re.match(r"^([A-Z0-9]{1,4})-?0*(\d+)$", sn) if ("-" in sn or sn[:1].isalpha()) else None
    d["serie_numero"] = f"{m.group(1)}-{int(m.group(2))}" if m else (sn or None)
    try:
        d["fecha_emision"] = date.fromisoformat(str(d.get("fecha_emision") or "")[:10]).isoformat()
    except ValueError:
        d["fecha_emision"] = None
    for k in ("subtotal", "igv", "total"):
        d[k] = num(d.get(k))
    mon = str(d.get("moneda") or "PEN").upper()
    d["moneda"] = "USD" if mon in ("USD", "US$", "DOLARES", "DÓLARES", "$") else "PEN"
    d["razon_social_emisor"] = re.sub(r"\s+", " ", str(d.get("razon_social_emisor") or "")).strip() or None
    desc = re.sub(r"<[^>]+>", " ", str(d.get("descripcion") or ""))      # algunos XML traen <strong> etc.
    d["descripcion"] = re.sub(r"\s+", " ", desc).strip()[:120] or None
    return d


COMPROBANTES = ("Factura", "Boleta", "Nota de crédito", "Nota de débito")
CON_SUSTENTO = ("Factura", "Boleta", "Nota de crédito", "Nota de débito")   # a nombre del RUC del negocio


def tipo_cambio(fecha, _profundidad=0):
    """Tipo de cambio SUNAT (venta) del día de la compra. Si ese día no hay publicación (domingo, feriado) se usa el
    último anterior. Fuente: www.sunat.gob.pe/a/txt/tipoCambio.txt (hoy) o api.apis.net.pe (fechas pasadas, origen SUNAT)."""
    import urllib.request
    f = date.fromisoformat(str(fecha)[:10])
    with engine.connect() as c:
        v = c.execute(text("SELECT venta FROM tipo_cambio_sunat WHERE fecha = :f"), {"f": f}).scalar()
    if v:
        return Decimal(v)
    import time as _t
    venta = compra = fuente = None
    for intento in range(4):          # la API gratuita limita consultas seguidas (HTTP 429): se espera y reintenta
        try:
            req = urllib.request.Request(f"https://api.apis.net.pe/v1/tipo-cambio-sunat?fecha={f.isoformat()}",
                                         headers={"User-Agent": "Mozilla/5.0"})
            j = json.loads(urllib.request.urlopen(req, timeout=20).read())
            if j.get("venta"):
                venta, compra, fuente = Decimal(str(j["venta"])), Decimal(str(j.get("compra") or j["venta"])), "apis.net.pe (SUNAT)"
            break
        except Exception as e:
            print(f"   tipo de cambio {f}: {e}")
            if "429" not in str(e):
                break
            _t.sleep(5 * (intento + 1))
    if venta is None and f == date.today():
        try:
            req = urllib.request.Request("https://www.sunat.gob.pe/a/txt/tipoCambio.txt", headers={"User-Agent": "Mozilla/5.0"})
            partes = urllib.request.urlopen(req, timeout=20).read().decode().strip().split("|")
            compra, venta, fuente = Decimal(partes[1]), Decimal(partes[2]), "sunat.gob.pe"
        except Exception as e:
            print(f"   tipo de cambio SUNAT hoy: {e}")
    if venta is None:
        with engine.connect() as c:
            v = c.execute(text("""SELECT venta FROM tipo_cambio_sunat WHERE fecha < :f AND fecha >= :f - 7
                                  ORDER BY fecha DESC LIMIT 1"""), {"f": f}).scalar()
        if v:
            return Decimal(v)
        if _profundidad < 7:                       # día sin publicación: el último día anterior publicado
            return tipo_cambio(f - timedelta(days=1), _profundidad + 1)
        raise RuntimeError(f"no hay tipo de cambio para {f}")
    with engine.begin() as c:
        c.execute(text("""INSERT INTO tipo_cambio_sunat (fecha, compra, venta, fuente) VALUES (:f, :c, :v, :s)
                          ON CONFLICT (fecha) DO NOTHING"""), {"f": f, "c": compra, "v": venta, "s": fuente})
    return venta


def en_soles(d):
    """(total_pen, tipo_cambio) de una compra."""
    if d.get("total") is None:
        return None, None
    if d.get("moneda") == "USD" and d.get("fecha_emision"):
        tc = tipo_cambio(d["fecha_emision"])
        return (d["total"] * tc).quantize(Decimal("0.01")), tc
    return d["total"], None


def problemas(d):
    """Por qué una compra leída queda «revisar»: solo problemas de LECTURA (lista vacía = se registra)."""
    p = []
    if not d.get("fecha_emision"):
        p.append("no se leyó la fecha")
    if d.get("total") is None:
        p.append("no se leyó el total")
    if d.get("tipo") in COMPROBANTES:
        if not d.get("ruc_emisor") or len(d["ruc_emisor"]) != 11:
            p.append("no se leyó bien el RUC del proveedor")
        if not d.get("serie_numero") or "-" not in d["serie_numero"]:
            p.append("no se leyó bien la serie-número")
    if d.get("subtotal") is not None and d.get("igv") is not None and d.get("total") is not None:
        if abs(d["subtotal"] + d["igv"] - d["total"]) > Decimal("1.00"):
            p.append(f"subtotal + IGV ({d['subtotal'] + d['igv']}) no da el total ({d['total']})")
    return p


def motivo_sin_sustento(d):
    """Regla del usuario (19-dic): con sustento = factura o boleta (o su nota) a nombre de su RUC. Lo demás se registra
    igual como compra «sin sustento» (cuenta para el total de compras del mes y el estimado). None = con sustento."""
    if d.get("tipo") not in CON_SUSTENTO:
        return f"es {(d.get('tipo') or 'otro documento').lower()}, no factura ni boleta"
    if MI_RUC and d.get("ruc_receptor") != MI_RUC:
        return (f"está a nombre de otro documento ({d['ruc_receptor']}), no de tu RUC {MI_RUC}" if d.get("ruc_receptor")
                else f"no aparece tu RUC {MI_RUC}")
    return None


# ==========================================
# Lectura: XML UBL (exacto) o Haiku (PDF / foto)
# ==========================================
def _local(tag):
    return tag.rsplit("}", 1)[-1]


def _hijo(nodo, *ruta):
    for nombre in ruta:
        if nodo is None:
            return None
        nodo = next((h for h in nodo if _local(h.tag) == nombre), None)
    return nodo


def _txt(nodo, *ruta):
    n = _hijo(nodo, *ruta)
    return (n.text or "").strip() if n is not None and n.text else None


def leer_xml(datos):
    """Factura/nota electrónica en UBL 2.1. Devuelve dict o None si no es un comprobante (p. ej. la CDR)."""
    try:
        raiz = ET.fromstring(datos)
    except ET.ParseError:
        return None
    tipo_raiz = _local(raiz.tag)
    if tipo_raiz not in ("Invoice", "CreditNote", "DebitNote"):
        return None
    codigo = _txt(raiz, "InvoiceTypeCode") or {"CreditNote": "07", "DebitNote": "08"}.get(tipo_raiz, "01")
    prov = _hijo(raiz, "AccountingSupplierParty", "Party")
    cli = _hijo(raiz, "AccountingCustomerParty", "Party")
    tot = _hijo(raiz, "LegalMonetaryTotal")
    if tot is None:
        tot = _hijo(raiz, "RequestedMonetaryTotal")
    igv = None
    tt = _hijo(raiz, "TaxTotal")
    if tt is not None:
        igv = _txt(tt, "TaxAmount")
    lineas = [_txt(l, "Item", "Description") for l in raiz if _local(l.tag) in ("InvoiceLine", "CreditNoteLine", "DebitNoteLine")]
    desc = "; ".join(x for x in lineas if x)[:80] or None
    return {
        "es_comprobante": True,
        "tipo": TIPOS.get(codigo, "Otro"),
        "serie_numero": _txt(raiz, "ID"),
        "fecha_emision": _txt(raiz, "IssueDate"),
        "ruc_emisor": _txt(prov, "PartyIdentification", "ID"),
        "razon_social_emisor": _txt(prov, "PartyLegalEntity", "RegistrationName") or _txt(prov, "PartyName", "Name"),
        "ruc_receptor": _txt(cli, "PartyIdentification", "ID"),
        "nombre_receptor": _txt(cli, "PartyLegalEntity", "RegistrationName"),
        "moneda": _txt(raiz, "DocumentCurrencyCode") or "PEN",
        "subtotal": _txt(tot, "LineExtensionAmount") if tot is not None else None,
        "igv": igv,
        "total": _txt(tot, "PayableAmount") if tot is not None else None,
        "descripcion": desc,
        "_fuente": "xml",
    }


def leer_con_haiku(datos, ext, nota=None):
    with tempfile.TemporaryDirectory(prefix="factura_") as tmp:
        ruta = os.path.join(tmp, f"comprobante.{ext}")
        with open(ruta, "wb") as f:
            f.write(datos)
        extra = (f"\nContexto: quien lo envió escribió «{nota.replace('»', '\"')[:300]}»." if nota else "")
        r = subprocess.run([CLAUDE, "-p", PROMPT.format(ruta=ruta, nota=extra), "--model", MODELO,
                            "--output-format", "json", "--tools", "Read", "--allowedTools", "Read"],
                           capture_output=True, text=True, timeout=240, cwd=tmp)
    if r.returncode != 0:
        raise RuntimeError(f"claude terminó con código {r.returncode}: {(r.stderr or r.stdout)[-300:]}")
    salida = json.loads(r.stdout)
    if salida.get("is_error"):
        raise RuntimeError(f"claude devolvió error: {str(salida.get('result'))[:300]}")
    m = re.search(r"\{.*\}", salida.get("result", ""), re.S)
    if not m:
        raise RuntimeError(f"respuesta sin JSON: {salida.get('result', '')[:200]}")
    d = json.loads(m.group(0))
    d["_fuente"] = "haiku"
    return d


def expandir(nombre, datos):
    """Un adjunto → lista de (nombre, bytes, ext). Los ZIP se abren (dentro suele venir el XML y el PDF)."""
    ext = extension(nombre, datos)
    if ext != "zip":
        return [(nombre, datos, ext)]
    salida = []
    try:
        with zipfile.ZipFile(io.BytesIO(datos)) as z:
            for info in z.infolist():
                if info.is_dir() or info.file_size > MAX_ARCHIVO:
                    continue
                b = z.read(info)
                e = extension(info.filename, b)
                if e in ("pdf", "xml", "jpg", "png"):
                    salida.append((os.path.basename(info.filename), b, e))
    except zipfile.BadZipFile:
        pass
    return salida


# ==========================================
# Synology
# ==========================================
def _ssh(cmd, stdin=None):
    r = subprocess.run(["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=20", NAS_SSH, cmd],
                       input=stdin, capture_output=True, timeout=180)
    if r.returncode != 0:
        raise RuntimeError(f"Synology: {r.stderr.decode(errors='ignore')[-300:]}")
    return r.stdout.decode(errors="ignore")


def subir_nas(datos, carpeta, nombre):
    """Copia por SSH, verifica el sha256 y devuelve la ruta final (no pisa un archivo distinto con el mismo nombre)."""
    _ssh(f"mkdir -p {shlex.quote(carpeta)}")
    base, ext = os.path.splitext(nombre)
    final = f"{carpeta}/{nombre}"
    for i in range(2, 50):
        existe = _ssh(f"test -e {shlex.quote(final)} && sha256sum {shlex.quote(final)} || true").split()
        if not existe:
            break
        if existe[0] == sha(datos):
            return final
        final = f"{carpeta}/{base}_{i}{ext}"
    parcial = final + ".parcial"
    _ssh(f"cat > {shlex.quote(parcial)}", stdin=datos)
    if _ssh(f"sha256sum {shlex.quote(parcial)}").split()[0] != sha(datos):
        _ssh(f"rm -f {shlex.quote(parcial)}")
        raise RuntimeError("la copia en el Synology no coincide (se borró)")
    _ssh(f"mv -f {shlex.quote(parcial)} {shlex.quote(final)}")
    return final


def carpeta_y_nombre(d, ext, estado):
    if estado == "registrada" and d.get("fecha_emision"):
        f = date.fromisoformat(d["fecha_emision"])
        carpeta = f"{NAS_FACTURAS}/{f.year}/{f.month:02d}-{MESES[f.month - 1]}"
        partes = [f.isoformat(), d.get("ruc_emisor") or "", d.get("serie_numero") or "",
                  slug(d.get("razon_social_emisor")) if d.get("razon_social_emisor") else slug(d.get("tipo") or "COMPRA")]
        nombre = "_".join(p for p in partes if p) + f".{ext}"
    else:
        carpeta = f"{NAS_FACTURAS}/Por revisar"
        partes = [datetime.now().strftime("%Y-%m-%d_%H%M%S"), d.get("ruc_emisor") or "", d.get("serie_numero") or "",
                  slug(d.get("razon_social_emisor"), 30) if d.get("razon_social_emisor") else ""]
        nombre = "_".join(p for p in partes if p) + f".{ext}"
    return carpeta, nombre


# ==========================================
# Registro
# ==========================================
def registrar(d, archivos, origen, origen_detalle):
    """d = datos leídos (limpios); archivos = [(nombre, bytes, ext)]. Devuelve (id, estado, nuevo, motivo)."""
    probs = problemas(d)
    sin = motivo_sin_sustento(d)
    estado = "revisar" if probs else (d.get("_estado") or "registrada")     # _estado: «confirmar» (preguntar)
    motivo = "; ".join(probs) or d.get("_motivo") or sin
    sustento = sin is None
    d["_sustento"] = sustento
    total_pen, tc = en_soles(d)
    with engine.begin() as c:
        existente = None
        if d.get("_ref"):
            existente = c.execute(text("SELECT id, estado FROM facturas_compra WHERE ref_externa = :r"), {"r": d["_ref"]}).fetchone()
        if not existente and d.get("ruc_emisor") and d.get("serie_numero"):
            existente = c.execute(text("SELECT id, estado FROM facturas_compra WHERE ruc_emisor = :r AND serie_numero = :s"),
                                  {"r": d["ruc_emisor"], "s": d["serie_numero"]}).fetchone()
        if existente:
            id_f, nuevo = existente[0], False
            estado = existente[1]
            # el XML manda: si antes se leyó un PDF con Haiku y ahora llega el XML, se corrigen los datos
            if d.get("_fuente") == "xml":
                c.execute(text("""UPDATE facturas_compra SET tipo=:tipo, fecha_emision=:fe, razon_social=:rs, ruc_receptor=:rr,
                                  moneda=:mon, subtotal=:sub, igv=:igv, total=:tot, descripcion=COALESCE(:desc, descripcion),
                                  estado=:est, motivo=:mot, sustento=:sus, total_pen=:tpen, tipo_cambio=:tc WHERE id=:id"""),
                          {"tipo": d.get("tipo"), "fe": d["fecha_emision"], "rs": d.get("razon_social_emisor"),
                           "rr": d.get("ruc_receptor"), "mon": d["moneda"], "sub": d["subtotal"], "igv": d["igv"],
                           "tot": d["total"], "desc": d.get("descripcion"), "est": "revisar" if probs else "registrada",
                           "mot": motivo, "sus": sustento, "tpen": total_pen, "tc": tc, "id": id_f})
                estado = "revisar" if probs else "registrada"
        else:
            nuevo = True
            id_f = c.execute(text("""
                INSERT INTO facturas_compra (tipo, serie_numero, fecha_emision, ruc_emisor, razon_social, ruc_receptor,
                    moneda, subtotal, igv, total, descripcion, origen, origen_detalle, estado, motivo, sustento, datos,
                    ref_externa, total_pen, tipo_cambio)
                VALUES (:tipo, :sn, :fe, :re, :rs, :rr, :mon, :sub, :igv, :tot, :desc, :ori, :det, :est, :mot, :sus,
                        CAST(:datos AS JSONB), :ref, :tpen, :tc)
                RETURNING id"""),
                {"tipo": d.get("tipo"), "sn": d.get("serie_numero"), "fe": d.get("fecha_emision"), "re": d.get("ruc_emisor"),
                 "rs": d.get("razon_social_emisor"), "rr": d.get("ruc_receptor"), "mon": d["moneda"], "sub": d["subtotal"],
                 "igv": d["igv"], "tot": d["total"], "desc": d.get("descripcion"), "ori": origen,
                 "det": (origen_detalle or "")[:500], "est": estado, "mot": motivo, "sus": sustento,
                 "datos": json.dumps(d, default=str, ensure_ascii=False), "ref": d.get("_ref"), "tpen": total_pen,
                 "tc": tc}).scalar()
    agregados = 0
    for nombre, datos, ext in archivos:
        h = sha(datos)
        with engine.connect() as c:
            if c.execute(text("SELECT 1 FROM facturas_compra_archivos WHERE sha256 = :h"), {"h": h}).scalar():
                continue
        carpeta, nombre_nas = carpeta_y_nombre(d, ext, estado)
        ruta = subir_nas(datos, carpeta, nombre_nas)
        with engine.begin() as c:
            c.execute(text("""INSERT INTO facturas_compra_archivos (id_factura, sha256, nombre_original, extension, ruta_nas, bytes)
                              VALUES (:f, :h, :n, :e, :r, :b) ON CONFLICT (sha256) DO NOTHING"""),
                      {"f": id_f, "h": h, "n": (nombre or "")[:200], "e": ext, "r": ruta, "b": len(datos)})
        agregados += 1
    if nuevo:
        try:
            enlazar_duplicado(id_f)
        except Exception as e:
            print(f"   no se pudo revisar duplicados de #{id_f}: {e}")
    return id_f, estado, nuevo, motivo, agregados


PAGOS_SIN_COMPROBANTE = ("Pago con tarjeta", "Pago sin comprobante")
DIAS_DUPLICADO = 5


def enlazar_duplicado(id_f):
    """Un pago sin sustento (tarjeta, sin comprobante) y el comprobante que llega antes o después son la MISMA compra.
    Se busca la pareja por monto igual y fecha cercana (±5 días; el nombre no sirve: «PUNTO.PE» en la tarjeta es
    «RED CIENTIFICA PERUANA» en la factura). Una sola pareja → el pago queda «duplicada» (no suma) y se avisa;
    varias → se pregunta en el grupo SUNAT. Devuelve el id del pago marcado o None."""
    with engine.connect() as c:
        f = c.execute(text("SELECT * FROM facturas_compra WHERE id = :i"), {"i": id_f}).mappings().first()
    if not f or f["estado"] not in ("registrada", "confirmar") or f["total"] is None or not f["fecha_emision"]:
        return None
    es_pago = f["tipo"] in PAGOS_SIN_COMPROBANTE and not f["sustento"]
    if not es_pago and not f["sustento"]:
        return None          # p. ej. boleta sin RUC o pedido AliExpress: no tienen «pareja»
    otro_lado = ("sustento = TRUE AND estado = 'registrada' AND NOT EXISTS (SELECT 1 FROM facturas_compra x "
                 "WHERE x.id_relacionada = facturas_compra.id)") if es_pago else \
                ("sustento = FALSE AND tipo IN :pagos AND estado IN ('registrada', 'confirmar') AND id_relacionada IS NULL")
    from sqlalchemy import bindparam
    q = text(f"""SELECT id, fecha_emision, razon_social, tipo, total, moneda, total_pen, estado FROM facturas_compra
                 WHERE id <> :i AND {otro_lado}
                   AND ABS(fecha_emision - CAST(:f AS DATE)) <= :dias
                   AND ((moneda = :mon AND total = :tot)
                        OR (moneda <> :mon AND ABS(total_pen - :tpen) <= GREATEST(0.05, ABS(:tpen) * 0.03)))
                 ORDER BY ABS(fecha_emision - CAST(:f AS DATE)), id""")
    if not es_pago:
        q = q.bindparams(bindparam("pagos", expanding=True))
    with engine.connect() as c:
        params = {"i": id_f, "f": f["fecha_emision"], "dias": DIAS_DUPLICADO, "mon": f["moneda"], "tot": f["total"],
                  "tpen": f["total_pen"] or f["total"]}
        if not es_pago:
            params["pagos"] = list(PAGOS_SIN_COMPROBANTE)
        cands = c.execute(q, params).mappings().fetchall()
    if not cands:
        return None
    if len(cands) > 1:
        lista = ", ".join(f"#{x['id']} {x['fecha_emision']:%d/%m} {x['razon_social']}" for x in cands)
        avisar(f"❓ La compra *#{id_f}* ({f['razon_social']}, S/ {f['total_pen']:,.2f}, {f['fecha_emision']:%d/%m}) podría ser "
               f"la misma que: {lista}. ¿Cuál es? Responde por ejemplo «#{id_f} es la #{cands[0]['id']}» o «#{id_f} es otra».")
        return None
    o = cands[0]
    pago, comp = (f, o) if es_pago else (o, f)
    with engine.begin() as c:
        c.execute(text("""UPDATE facturas_compra SET estado = 'duplicada', id_relacionada = :c,
                          motivo = :m WHERE id = :p"""),
                  {"c": comp["id"], "p": pago["id"],
                   "m": f"misma compra que la #{comp['id']} ({comp['tipo']}, que sí suma)"})
    avisar(f"🔗 El pago *#{pago['id']}* ({pago['razon_social']}, S/ {pago['total_pen']:,.2f}) es la misma compra que la "
           f"*#{comp['id']}* ({comp['tipo']} de {comp['razon_social']}): dejo solo la #{comp['id']} para no contarla dos veces. "
           f"Si no es así, dime «#{pago['id']} es otra».")
    return pago["id"]


def separar_duplicado(id_pago):
    """Deshace el enlace: el pago vuelve a sumar por su cuenta."""
    with engine.begin() as c:
        n = c.execute(text("""UPDATE facturas_compra SET estado = 'registrada', id_relacionada = NULL,
                              motivo = 'separada a mano: no es la misma compra' WHERE id = :i AND estado = 'duplicada'"""),
                      {"i": id_pago}).rowcount
    if not n:
        raise ValueError(f"la #{id_pago} no está marcada como duplicada")
    generar_indice()


def unir_duplicado(id_pago, id_comprobante):
    with engine.begin() as c:
        n = c.execute(text("""UPDATE facturas_compra SET estado = 'duplicada', id_relacionada = :c,
                              motivo = :m WHERE id = :p AND sustento = FALSE"""),
                      {"c": id_comprobante, "p": id_pago, "m": f"misma compra que la #{id_comprobante} (unida a mano)"}).rowcount
    if not n:
        raise ValueError(f"la #{id_pago} no es un pago sin sustento")
    generar_indice()


def descripcion_corta(d):
    mon = "US$" if d.get("moneda") == "USD" else "S/"
    partes = [f"*{d.get('razon_social_emisor') or 'Proveedor ?'}*", f"{d.get('tipo') or 'Comprobante'} {d.get('serie_numero') or '?'}"]
    if d.get("fecha_emision"):
        partes.append(datetime.fromisoformat(d["fecha_emision"]).strftime("%d/%m/%Y"))
    if d.get("total") is not None:
        partes.append(f"{mon} {d['total']:,.2f}" + (f" (IGV {d['igv']:,.2f})" if d.get("igv") is not None else ""))
    return " · ".join(partes)


def avisar(texto):
    try:
        from grupos_wsp import enviar_a_grupo
        enviar_a_grupo(GRUPO_SUNAT, texto, "principal", respaldo_tel=ALERTA_TEL)
    except Exception as e:
        print(f"[facturas] no se pudo avisar: {e}")


def aviso_registro(d, id_f, estado, nuevo, motivo, agregados, origen):
    via = "📧 correo" if origen == "correo" else "WhatsApp"
    if not nuevo and not agregados:
        return None  # el mismo archivo otra vez: no se molesta
    if not nuevo:
        return f"🧾 {descripcion_corta(d)} ya estaba registrada (#{id_f}); guardé el archivo que faltaba ({via})."
    if estado == "registrada" and d.get("_sustento"):
        return f"🧾 Compra registrada *con sustento* (#{id_f}, {via}): {descripcion_corta(d)}. Guardada en el Synology."
    if estado == "registrada":
        return (f"🧾 Compra registrada *sin sustento* (#{id_f}, {via}): {descripcion_corta(d)}.\n"
                f"Motivo: {motivo}. Suma para el total de compras del mes, pero no vale como comprobante.")
    return (f"⚠️ Compra #{id_f} ({via}) quedó *por revisar*: {motivo}.\n{descripcion_corta(d)}\n"
            f"Está en Synology → Facturas/Por revisar. Dime aquí los datos correctos o corrígela en el panel "
            f"(Compras → Facturas de compra).")


def procesar_documentos(adjuntos, origen, origen_detalle, nota=None):
    """adjuntos = [(nombre, bytes)] de un mismo correo o mensaje. Devuelve lista de avisos."""
    piezas = []
    for nombre, datos in adjuntos:
        if len(datos) <= MAX_ARCHIVO:
            piezas.extend(expandir(nombre, datos))
    xmls, otros = [], []
    for nombre, datos, ext in piezas:
        if ext == "xml":
            d = leer_xml(datos)
            if d:
                xmls.append((limpiar_datos(d), (nombre, datos, ext)))
        elif ext in ("pdf", "jpg", "png", "webp"):
            otros.append((nombre, datos, ext))
    facturas = []          # [(datos, [archivos])]
    for d, archivo in xmls:
        facturas.append((d, [archivo]))
    for archivo in otros:
        nombre, datos, ext = archivo
        # el PDF que acompaña al XML: se une por serie-número en el nombre, o si hay un solo XML
        dueño = None
        for d, lista in facturas:
            sn = (d.get("serie_numero") or "").split("-")
            if len(sn) == 2 and sn[0] in (nombre or "").upper() and str(int(sn[1])) in re.sub(r"\D0*", " ", nombre or ""):
                dueño = lista
                break
        if dueño is None and len(xmls) == 1:
            dueño = facturas[0][1]
        if dueño is not None:
            dueño.append(archivo)
            continue
        leido = leer_con_haiku(datos, ext, nota)
        if not leido.get("es_comprobante"):
            print(f"   {nombre}: no es comprobante ({leido.get('que_es')})")
            continue
        if origen == "correo" and leido.get("tipo") not in COMPROBANTES + ("Ticket", "Recibo"):
            print(f"   {nombre}: en el correo solo se toman comprobantes ({leido.get('tipo')})")
            continue
        facturas.append((limpiar_datos(leido), [archivo]))
    # las boletas que emite el propio negocio (EB01-…) son ventas, no compras
    facturas = [(d, a) for d, a in facturas if not (MI_RUC and d.get("ruc_emisor") == MI_RUC)]
    avisos = []
    for d, archivos in facturas:
        id_f, estado, nuevo, motivo, agregados = registrar(d, archivos, origen, origen_detalle)
        print(f"   factura #{id_f} {estado} {'nueva' if nuevo else 'ya existía'} ({agregados} archivos): {descripcion_corta(d)}")
        a = aviso_registro(d, id_f, estado, nuevo, motivo, agregados, origen)
        if a:
            avisos.append(a)
    return facturas, avisos


# ==========================================
# WhatsApp: grupo SUNAT
# ==========================================
def procesar_whatsapp():
    desde = ajuste("facturas_wsp_desde")
    with engine.connect() as c:
        msgs = c.execute(text("""
            SELECT id_mensaje, contenido, archivo_data FROM mensajes_grupo
            WHERE grupo_id = :g AND archivo_data IS NOT NULL AND fecha >= CAST(:d AS TIMESTAMP)
              AND NOT EXISTS (SELECT 1 FROM facturas_compra_vistos v WHERE v.origen = 'whatsapp' AND v.ref = mensajes_grupo.id_mensaje::text)
            ORDER BY id_mensaje"""), {"g": GRUPO_SUNAT, "d": desde}).fetchall()
    cambios = False
    for id_m, contenido, archivo in msgs:
        datos = bytes(archivo)
        # el mismo archivo llega por las dos líneas (KM y LENTES): si ya se procesó, se ignora
        with engine.connect() as c:
            if c.execute(text("SELECT 1 FROM facturas_compra_archivos WHERE sha256 = :h"), {"h": sha(datos)}).scalar():
                marcar_visto("whatsapp", str(id_m), "archivo ya registrado")
                continue
        nota = (contenido or "").strip()
        if nota.startswith(("📷", "🎥", "🎵", "📄", "🖼")):
            nota = ""
        print(f"[facturas] {datetime.now():%H:%M:%S} WhatsApp mensaje {id_m}")
        try:
            facturas, avisos = procesar_documentos([(f"whatsapp_{id_m}", datos)], "whatsapp", nota or "Grupo SUNAT", nota)
        except Exception as e:
            print(f"   error: {e}")
            n = ya_visto_intentos(id_m)
            if n >= 3:
                marcar_visto("whatsapp", str(id_m), f"error: {e}")
                avisar(f"⚠️ No pude leer el archivo que mandaron (3 intentos): {str(e)[:200]}. Vuelve a enviarlo o "
                       "pásame los datos por aquí.")
            continue
        marcar_visto("whatsapp", str(id_m), f"{len(facturas)} comprobantes")
        for a in avisos:
            avisar(a)
        cambios = cambios or bool(facturas)
    return cambios


_intentos = {}


def ya_visto_intentos(id_m):
    """Cuenta intentos fallidos por mensaje (en la tabla de vistos con prefijo, para que sobreviva entre corridas)."""
    ref = f"intento:{id_m}"
    with engine.begin() as c:
        n = c.execute(text("""INSERT INTO facturas_compra_vistos (origen, ref, resultado) VALUES ('whatsapp', :r, '1')
                              ON CONFLICT (origen, ref) DO UPDATE SET resultado = (facturas_compra_vistos.resultado::int + 1)::text
                              RETURNING resultado"""), {"r": ref}).scalar()
    return int(n)


# ==========================================
# Correo Gmail (IMAP, solo lectura)
# ==========================================
def _decod(v):
    partes = []
    for s, cod in email.header.decode_header(v or ""):
        partes.append(s.decode(cod or "utf-8", errors="ignore") if isinstance(s, bytes) else s)
    return "".join(partes)


def conectar_gmail(cuenta=1):
    sufijo = "" if cuenta == 1 else str(cuenta)
    usuario = os.getenv(f"GMAIL_USER{sufijo}", "").strip()
    clave = os.getenv(f"GMAIL_APP_PASSWORD{sufijo}", "").replace(" ", "").strip()
    if not usuario or not clave:
        raise RuntimeError(f"faltan GMAIL_USER{sufijo} y GMAIL_APP_PASSWORD{sufijo} en el .env")
    m = imaplib.IMAP4_SSL("imap.gmail.com", timeout=60)
    m.login(usuario, clave)
    # «Todos» los correos (también los archivados o con etiqueta), en solo lectura
    carpeta = "INBOX"
    typ, lista = m.list()
    for linea in lista or []:
        l = linea.decode(errors="ignore")
        if "\\All" in l:
            carpeta = l.rsplit(' "/" ', 1)[-1].strip()
            break
    m.select(carpeta, readonly=True)
    return m


def procesar_correo(simular=False):
    desde = date.fromisoformat(ajuste("facturas_correo_desde")[:10])
    m = conectar_gmail()
    try:
        consulta = f'has:attachment after:{desde:%Y/%m/%d} (filename:pdf OR filename:xml OR filename:zip)'
        typ, data = m.search(None, "X-GM-RAW", f'"{consulta}"')
        ids = (data[0] or b"").split()
        print(f"[facturas] correo: {len(ids)} correos con adjuntos desde {desde}")
        cambios = False
        for i in ids:
            typ, meta = m.fetch(i, "(X-GM-MSGID)")
            gid = re.search(rb"X-GM-MSGID (\d+)", meta[0] if isinstance(meta[0], bytes) else meta[0][0]).group(1).decode()
            if ya_visto("correo", gid):
                continue
            typ, raw = m.fetch(i, "(BODY.PEEK[])")
            msg = email.message_from_bytes(raw[0][1])
            asunto, remitente = _decod(msg.get("Subject")), _decod(msg.get("From"))
            adjuntos = []
            for parte in msg.walk():
                nombre = _decod(parte.get_filename()) if parte.get_filename() else None
                if not nombre or parte.get_content_maintype() == "multipart":
                    continue
                if not re.search(r"\.(pdf|xml|zip)$", nombre, re.I):
                    continue
                datos = parte.get_payload(decode=True) or b""
                if datos:
                    adjuntos.append((nombre, datos))
            print(f" · {asunto[:70]} — {remitente[:50]} ({[a[0] for a in adjuntos]})")
            if simular:
                continue
            if not adjuntos:
                marcar_visto("correo", gid, "sin adjuntos útiles")
                continue
            try:
                facturas, avisos = procesar_documentos(adjuntos, "correo", f"{asunto} — {remitente}")
            except Exception as e:
                print(f"   error: {e}")      # se reintenta en la próxima corrida
                continue
            marcar_visto("correo", gid, f"{len(facturas)} comprobantes · {asunto[:200]}")
            for a in avisos:
                avisar(a)
            cambios = cambios or bool(facturas)
        return cambios
    finally:
        try:
            m.logout()
        except Exception:
            pass


# ==========================================
# Correcciones (panel y grupo SUNAT)
# ==========================================
CAMPOS_EDITABLES = {"tipo", "serie_numero", "fecha_emision", "ruc_emisor", "razon_social", "ruc_receptor", "moneda",
                    "subtotal", "igv", "total", "descripcion"}


def corregir(id_f, cambios, aceptar=False):
    """Corrige datos de una factura. Si queda sin problemas (o aceptar=True) pasa a «registrada» y sus archivos se
    mueven de «Por revisar» a la carpeta del mes con el nombre definitivo. Devuelve (estado, motivo)."""
    cambios = {k: v for k, v in cambios.items() if k in CAMPOS_EDITABLES}
    with engine.connect() as c:
        f = c.execute(text("SELECT * FROM facturas_compra WHERE id = :i"), {"i": id_f}).mappings().first()
    if not f:
        raise ValueError(f"no existe la factura #{id_f}")
    d = {"tipo": f["tipo"], "serie_numero": f["serie_numero"],
         "fecha_emision": f["fecha_emision"].isoformat() if f["fecha_emision"] else None,
         "ruc_emisor": f["ruc_emisor"], "razon_social_emisor": f["razon_social"], "ruc_receptor": f["ruc_receptor"],
         "moneda": f["moneda"], "subtotal": f["subtotal"], "igv": f["igv"], "total": f["total"],
         "descripcion": f["descripcion"]}
    for k, v in cambios.items():
        d["razon_social_emisor" if k == "razon_social" else k] = v
    d = limpiar_datos(d)
    probs = problemas(d)
    sin = motivo_sin_sustento(d)
    estado = "registrada" if (aceptar or not probs) else "revisar"
    motivo = sin if estado == "registrada" else "; ".join(probs)
    if estado == "registrada" and aceptar and probs:
        motivo = "aceptada a mano: " + "; ".join(probs + ([sin] if sin else []))
    with engine.begin() as c:
        c.execute(text("""UPDATE facturas_compra SET tipo=:tipo, serie_numero=:sn, fecha_emision=:fe, ruc_emisor=:re,
                          razon_social=:rs, ruc_receptor=:rr, moneda=:mon, subtotal=:sub, igv=:igv, total=:tot,
                          descripcion=:desc, estado=:est, motivo=:mot, sustento=:sus, total_pen=:tpen,
                          tipo_cambio=:tc WHERE id=:id"""),
                  {"tipo": d.get("tipo"), "sn": d.get("serie_numero"), "fe": d.get("fecha_emision"), "re": d.get("ruc_emisor"),
                   "rs": d.get("razon_social_emisor"), "rr": d.get("ruc_receptor"), "mon": d["moneda"], "sub": d["subtotal"],
                   "igv": d["igv"], "tot": d["total"], "desc": d.get("descripcion"), "est": estado, "mot": motivo,
                   "sus": sin is None, "tpen": en_soles(d)[0], "tc": en_soles(d)[1], "id": id_f})
        archivos = c.execute(text("SELECT id, extension, ruta_nas FROM facturas_compra_archivos WHERE id_factura = :i"),
                             {"i": id_f}).fetchall()
    if estado == "registrada" and d.get("fecha_emision"):
        for id_a, ext, ruta in archivos:
            carpeta, nombre = carpeta_y_nombre(d, ext, "registrada")
            destino = f"{carpeta}/{nombre}"
            if ruta == destino:
                continue
            _ssh(f"mkdir -p {shlex.quote(carpeta)} && test ! -e {shlex.quote(destino)} && "
                 f"mv {shlex.quote(ruta)} {shlex.quote(destino)} || true")
            if _ssh(f"test -e {shlex.quote(destino)} && echo si || true").strip() == "si":
                with engine.begin() as c:
                    c.execute(text("UPDATE facturas_compra_archivos SET ruta_nas = :r WHERE id = :i"), {"r": destino, "i": id_a})
    generar_indice()
    return estado, motivo


def registrar_manual(fecha, total, proveedor=None, descripcion=None, moneda="PEN", origen="manual", detalle=None):
    """Compra sin documento (o con uno que no se puede adjuntar): se anota para el total del mes, sin sustento."""
    d = limpiar_datos({"tipo": "Pago sin comprobante", "fecha_emision": fecha, "total": total, "moneda": moneda,
                       "razon_social_emisor": proveedor, "descripcion": descripcion})
    if not d["fecha_emision"] or d["total"] is None or d["total"] <= 0:
        raise ValueError("falta la fecha (AAAA-MM-DD) o el monto")
    id_f, estado, nuevo, motivo, _ = registrar(d, [], origen, detalle or "anotada a mano")
    generar_indice()
    return id_f


def leer_archivo_nas(ruta):
    r = subprocess.run(["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=20", NAS_SSH, f"cat {shlex.quote(ruta)}"],
                       capture_output=True, timeout=120)
    if r.returncode != 0:
        raise RuntimeError(r.stderr.decode(errors="ignore")[-200:])
    return r.stdout


# ==========================================
# Segunda cuenta Gmail (personal): pedidos AliExpress y consumos de tarjeta BCP
# ==========================================
# En esta cuenta NO se leen adjuntos: hay recibos personales (luz, edificio, internet) y los consumos ya llegan por BCP.
GASTO_NEGOCIO = r"FACEBK|FACEBOOK|META ?ADS|META PLATFORMS|TIKTOK|GOOGLE|ANTHROPIC|CLAUDE|OPENAI|PUNTO\.?PE|HOSTINGER|" \
                r"CLOUDFLARE|DIGITALOCEAN|AMAZON WEB|AWS|CANVA|CAPCUT|NAMECHEAP|GODADDY|WOOCOMMERCE|WORDPRESS"
GASTO_OTRO_PROCESO = r"ALIEXPRESS|SHALOM|SUNAT"        # AliExpress por sus correos; Shalom por factura; SUNAT = impuestos
GASTO_PERSONAL = r"SUPERMARKET|SUPERMERCADO|PLAZA ?VEA|TOTTUS|WONG|METRO|OXXO|TAMBO|KFC|BEMBOS|PIZZA|RESTAUR|" \
                 r"NETFLIX|SPOTIFY|DISNEY|UBER|CABIFY|DIDI|RAPPI|PEDIDOSYA"


def texto_correo(msg):
    import html as _html
    for tipo in ("text/html", "text/plain"):
        for parte in msg.walk():
            if parte.get_content_type() == tipo:
                t = parte.get_payload(decode=True).decode(parte.get_content_charset() or "utf-8", "ignore")
                if tipo == "text/html":
                    t = re.sub(r"(?is)<(script|style).*?</\1>", " ", t)
                    t = re.sub(r"<br\s*/?>|</(p|div|tr|td|li|h\d)>", "\n", t)
                    t = _html.unescape(re.sub(r"<[^>]+>", " ", t))
                lineas = [l.strip() for l in t.splitlines() if l.strip() and not set(l.strip()) <= set("\u200c .")]
                return "\n".join(lineas)
    return ""


def fecha_correo(msg):
    from zoneinfo import ZoneInfo
    try:
        return email.utils.parsedate_to_datetime(msg.get("Date")).astimezone(ZoneInfo("America/Lima")).date().isoformat()
    except Exception:
        return date.today().isoformat()


def _usd(t):
    m = re.search(r"Total del pedido\s*(US\s*\$|S/|\$)\s*([\d,.]+)", t)
    if not m:
        return None, None
    return ("PEN" if m.group(1) == "S/" else "USD"), num(m.group(2))


def procesar_aliexpress(msg, asunto, gid):
    """Devuelve (texto para el log, cambió algo)."""
    t = texto_correo(msg)
    fecha = fecha_correo(msg)
    pedido = re.search(r"\b(\d{15,17})\b", asunto + " " + t)
    pedido = pedido.group(1) if pedido else None
    a = asunto.lower()
    if "cancelado" in a or "cancelad" in t[:600].lower():
        if not pedido:
            return "cancelación sin número de pedido", False
        with engine.begin() as c:
            n = c.execute(text("""UPDATE facturas_compra SET estado = 'anulada', motivo = 'pedido cancelado por AliExpress'
                                  WHERE ref_externa = :r AND estado <> 'anulada'"""), {"r": f"aliexpress:{pedido}"}).rowcount
        return f"pedido {pedido} cancelado ({'anulado' if n else 'no estaba registrado'})", bool(n)
    if "reembolso" in a:
        m = re.search(r"([\d.,]+)\s*USD", t) or re.search(r"US\s*\$\s*([\d.,]+)", t)
        monto = num(m.group(1)) if m else None
        if not monto:
            return "reembolso sin monto", False
        with engine.connect() as c:
            ped = c.execute(text("SELECT id, estado FROM facturas_compra WHERE ref_externa = :r"),
                            {"r": f"aliexpress:{pedido}"}).fetchone() if pedido else None
        if pedido and not ped:
            return f"reembolso de pedido {pedido}, que no es del negocio", False
        if ped and ped[1] == "anulada":
            return f"reembolso de pedido {pedido} cancelado (ya no cuenta)", False
        d = {"tipo": "Reembolso", "fecha_emision": fecha, "moneda": "USD", "total": -monto,
             "razon_social_emisor": "AliExpress", "serie_numero": pedido,
             "descripcion": f"Reembolso AliExpress{' pedido ' + pedido if pedido else ''}", "_ref": f"aliexpress-reemb:{gid}"}
        if not pedido:      # no dice de qué pedido es: puede ser de otro negocio → se pregunta
            d["_estado"] = "confirmar"
            d["_motivo"] = "reembolso sin número de pedido: ¿es de un pedido de tu negocio?"
        registrar(limpiar_datos(d) | {"_estado": d.get("_estado"), "_motivo": d.get("_motivo"), "_ref": d["_ref"]},
                  [], "correo", asunto)
        return f"reembolso US$ {monto}", True
    if not pedido or not ("confirmado" in a or "enviado" in a):
        return "aviso de AliExpress sin compra", False
    moneda, total = _usd(t)
    if total is None:
        return f"pedido {pedido} sin total", False
    envio = re.search(r"Env[ií]o a\s*\n(.+?)\n", t)
    envio = envio.group(1) if envio else ""
    rucs = re.findall(r"RUC\s*:?\s*(\d{11})", envio)
    if rucs and MI_RUC not in rucs:
        return f"pedido {pedido} enviado a otro negocio (RUC {rucs[0]})", False
    items = re.findall(r"\n([^\n]{6,60}\.\.\.)\n", t)
    d = limpiar_datos({"tipo": "Pedido AliExpress", "fecha_emision": fecha, "moneda": moneda, "total": total,
                       "razon_social_emisor": "AliExpress", "serie_numero": pedido,
                       "descripcion": "; ".join(dict.fromkeys(items))[:120] or f"Pedido AliExpress {pedido}"})
    d["_ref"] = f"aliexpress:{pedido}"
    if not rucs:
        d["_estado"], d["_motivo"] = "confirmar", f"pedido AliExpress enviado a «{envio[:60]}»: ¿es de tu negocio?"
    with engine.connect() as c:
        if c.execute(text("SELECT 1 FROM facturas_compra WHERE ref_externa = :r"), {"r": d["_ref"]}).scalar():
            return f"pedido {pedido} ya registrado", False
    registrar(d, [], "correo", asunto)
    return f"pedido {pedido} {moneda} {total}", True


def procesar_consumo_bcp(msg, asunto, gid):
    t = texto_correo(msg).replace("\n", " ")
    m = re.search(r"consumo de\s+(S/|\$|US\$)\s*([\d,.]+)\s+con tu\s+(.+?)\s+en\s+(.+?)\.\s", t)
    if not m:
        return "consumo sin datos", False
    moneda = "PEN" if m.group(1) == "S/" else "USD"
    monto, comercio = num(m.group(2)), re.sub(r"\s+", " ", m.group(4)).strip()
    op = re.search(r"N[úu]mero de operaci[óo]n\s+(\d+)", t)
    f = re.search(r"Fecha y hora\s+(\d{1,2}) de (\w+) de (\d{4})", t)
    fecha = fecha_correo(msg)
    if f:
        mes = [x.lower() for x in MESES].index(f.group(2).lower()) + 1 if f.group(2).capitalize() in MESES else None
        if mes:
            fecha = date(int(f.group(3)), mes, int(f.group(1))).isoformat()
    cu = comercio.upper()
    palabra = lambda patron: re.search(rf"(?<![A-Z])(?:{patron})(?![A-Z])", cu)   # palabras completas (HUBERT ≠ UBER)
    if palabra(GASTO_OTRO_PROCESO):
        return f"{comercio}: lo registra otro proceso", False
    if palabra(GASTO_PERSONAL):
        return f"{comercio}: personal", False
    d = limpiar_datos({"tipo": "Pago con tarjeta", "fecha_emision": fecha, "moneda": moneda, "total": monto,
                       "razon_social_emisor": comercio, "descripcion": f"Consumo tarjeta BCP en {comercio}"})
    d["_ref"] = f"bcp:{op.group(1) if op else gid}:{fecha}"
    if not palabra(GASTO_NEGOCIO):
        umbral = Decimal(ajuste("compras_preguntar_desde_soles") or "20")
        soles = en_soles(d)[0] or monto
        if soles < umbral:
            return f"{comercio} S/ {soles}: menor a S/ {umbral}, no se pregunta", False
        d["_estado"], d["_motivo"] = "confirmar", "¿es un gasto del negocio?"
    with engine.connect() as c:
        if c.execute(text("SELECT 1 FROM facturas_compra WHERE ref_externa = :r"), {"r": d["_ref"]}).scalar():
            return f"{comercio}: ya registrado", False
    registrar(d, [], "correo", asunto)
    return f"{comercio} {moneda} {monto} ({d.get('_estado') or 'negocio'})", True


def procesar_correo2(simular=False):
    desde = date.fromisoformat(ajuste("facturas_correo2_desde")[:10])
    m = conectar_gmail(2)
    cambios = False
    with engine.connect() as c:
        ultimo_id = c.execute(text("SELECT COALESCE(MAX(id), 0) FROM facturas_compra")).scalar()
    try:
        for consulta, funcion in ((f"from:aliexpress after:{desde:%Y/%m/%d}", procesar_aliexpress),
                                  (f'subject:"Realizaste un consumo" after:{desde:%Y/%m/%d}', procesar_consumo_bcp)):
            typ, data = m.search(None, "X-GM-RAW", f'"{consulta.replace(chr(34), chr(92) + chr(34))}"')
            ids = (data[0] or b"").split()
            print(f"[compras] cuenta 2 · {consulta}: {len(ids)} correos")
            for i in ids:
                typ, meta = m.fetch(i, "(X-GM-MSGID)")
                gid = re.search(rb"X-GM-MSGID (\d+)", meta[0] if isinstance(meta[0], bytes) else meta[0][0]).group(1).decode()
                if ya_visto("correo2", gid):
                    continue
                typ, raw = m.fetch(i, "(BODY.PEEK[])")
                msg = email.message_from_bytes(raw[0][1])
                asunto = _decod(msg.get("Subject"))
                if simular:
                    print(" ·", asunto[:90])
                    continue
                try:
                    resultado, cambio = funcion(msg, asunto, gid)
                except Exception as e:
                    print(f"   error en «{asunto[:60]}»: {e}")
                    continue
                print(f" · {asunto[:70]} → {resultado}")
                marcar_visto("correo2", gid, resultado)
                cambios = cambios or cambio
    finally:
        try:
            m.logout()
        except Exception:
            pass
    # resumen al grupo de lo que se registró solo (lo «por confirmar» va en su propio mensaje)
    with engine.connect() as c:
        nuevas = c.execute(text("""SELECT id, fecha_emision, razon_social, moneda, total, total_pen, tipo FROM facturas_compra
                                   WHERE id > :u AND estado = 'registrada' AND origen = 'correo' ORDER BY fecha_emision, id"""),
                           {"u": ultimo_id}).fetchall()
        anuladas = c.execute(text("""SELECT id, serie_numero FROM facturas_compra WHERE estado = 'anulada'
                                     AND COALESCE(datos->>'_avisada', '') = ''""")).fetchall()
    if nuevas or anuladas:
        lineas = [f"• #{f.id} {f.fecha_emision:%d/%m} · {f.razon_social} · S/ {f.total_pen:,.2f}"
                  + (f" (US$ {f.total:,.2f})" if f.moneda == "USD" else "") for f in nuevas]
        lineas += [f"• #{f.id} pedido AliExpress {f.serie_numero}: cancelado, no cuenta" for f in anuladas]
        avisar("🧾 *Compras del correo personal* (sin sustento, suman al total del mes):\n" + "\n".join(lineas))
        if anuladas:
            with engine.begin() as c:
                c.execute(text("""UPDATE facturas_compra SET datos = COALESCE(datos, '{}'::jsonb) || '{"_avisada": "1"}'::jsonb
                                  WHERE id = ANY(:ids)"""), {"ids": [f.id for f in anuladas]})
    return cambios


def preguntar_pendientes():
    """Avisa en el grupo SUNAT las compras que esperan «sí/no» (una vez por compra)."""
    with engine.connect() as c:
        filas = c.execute(text("""SELECT id, fecha_emision, razon_social, moneda, total, total_pen, motivo FROM facturas_compra
                                  WHERE estado = 'confirmar' AND COALESCE(datos->>'_preguntado', '') = ''
                                  ORDER BY fecha_emision, id""")).fetchall()
    if not filas:
        return
    lineas = []
    for f in filas:
        monto = f"S/ {f.total_pen:,.2f}" + (f" (US$ {f.total:,.2f})" if f.moneda == "USD" else "")
        lineas.append(f"• *#{f.id}* {f.fecha_emision:%d/%m} · {f.razon_social} · {monto} — {f.motivo}")
    avisar("❓ *Compras por confirmar* (no sé si son del negocio; mientras tanto no suman):\n" + "\n".join(lineas)
           + "\nResponde por ejemplo «#12 sí» o «#12 no» (puedes poner varias: «sí #12 #13, no #14»).")
    with engine.begin() as c:
        c.execute(text("""UPDATE facturas_compra SET datos = COALESCE(datos, '{}'::jsonb) || '{"_preguntado": "1"}'::jsonb
                          WHERE id = ANY(:ids)"""), {"ids": [f.id for f in filas]})


def confirmar(id_f, es_negocio):
    with engine.begin() as c:
        f = c.execute(text("SELECT estado FROM facturas_compra WHERE id = :i"), {"i": id_f}).fetchone()
        if not f:
            raise ValueError(f"no existe la compra #{id_f}")
        if f[0] != "confirmar":
            raise ValueError(f"la compra #{id_f} no está por confirmar (estado {f[0]})")
        c.execute(text("""UPDATE facturas_compra SET estado = :e, motivo = :m WHERE id = :i"""),
                  {"e": "registrada" if es_negocio else "descartada",
                   "m": "confirmada como gasto del negocio" if es_negocio else "no es del negocio (confirmado)", "i": id_f})
    generar_indice()


# ==========================================
# Índice Excel en el Synology
# ==========================================
def generar_indice():
    from openpyxl import Workbook
    from openpyxl.styles import Font, PatternFill
    with engine.connect() as c:
        filas = c.execute(text("""
            SELECT f.id, f.fecha_emision, f.tipo, f.serie_numero, f.ruc_emisor, f.razon_social, f.moneda, f.subtotal,
                   f.igv, f.total, f.tipo_cambio, f.total_pen, f.descripcion, f.origen, f.estado, f.sustento, f.motivo,
                   f.creado,
                   (SELECT string_agg(a.ruta_nas, ' | ' ORDER BY a.id) FROM facturas_compra_archivos a WHERE a.id_factura = f.id)
                       AS archivos
            FROM facturas_compra f ORDER BY f.fecha_emision NULLS LAST, f.id""")).mappings().fetchall()
    fl = lambda v: float(v) if v is not None else None
    wb = Workbook()
    ws = wb.active
    ws.title = "Compras"
    ws.append(["#", "Fecha emisión", "Tipo", "Serie-Número / Pedido", "RUC proveedor", "Proveedor", "Moneda", "Subtotal",
               "IGV", "Total", "Tipo de cambio", "Total S/", "Descripción", "Origen", "Estado", "Sustento", "Observación",
               "Registrada", "Archivos en Synology"])
    for f in filas:
        ws.append([f["id"], f["fecha_emision"], f["tipo"], f["serie_numero"], f["ruc_emisor"], f["razon_social"], f["moneda"],
                   fl(f["subtotal"]), fl(f["igv"]), fl(f["total"]), fl(f["tipo_cambio"]), fl(f["total_pen"]), f["descripcion"],
                   f["origen"], f["estado"], "Sí" if f["sustento"] else "No", f["motivo"], f["creado"],
                   (f["archivos"] or "").replace(NAS_FACTURAS + "/", "")])
    resumen = wb.create_sheet("Por mes")
    resumen.append(["Mes", "Compras", "Con sustento (S/)", "Sin sustento (S/)", "Total compras (S/)", "IGV (de las con sustento)"])
    meses = {}
    for f in filas:
        if f["estado"] != "registrada" or not f["fecha_emision"]:
            continue
        signo = -1 if f["tipo"] == "Nota de crédito" else 1
        r = meses.setdefault(f["fecha_emision"].strftime("%Y-%m"), [0, 0.0, 0.0, 0.0])
        r[0] += 1
        r[1 if f["sustento"] else 2] += signo * float(f["total_pen"] or 0)
        if f["sustento"]:
            r[3] += signo * float(f["igv"] or 0)
    for mes, r in sorted(meses.items(), reverse=True):
        resumen.append([mes, r[0], round(r[1], 2), round(r[2], 2), round(r[1] + r[2], 2), round(r[3], 2)])
    for hoja in (ws, resumen):
        for celda in hoja[1]:
            celda.font = Font(bold=True, color="FFFFFF")
            celda.fill = PatternFill("solid", fgColor="1F4E78")
        hoja.freeze_panes = "A2"
        for col in hoja.columns:
            ancho = max(len(str(c.value or "")) for c in col)
            hoja.column_dimensions[col[0].column_letter].width = min(max(10, ancho + 2), 60)
    buf = io.BytesIO()
    wb.save(buf)
    datos = buf.getvalue()
    _ssh(f"mkdir -p {shlex.quote(NAS_FACTURAS)}")
    parcial = f"{NAS_FACTURAS}/.registro_facturas.xlsx.parcial"
    _ssh(f"cat > {shlex.quote(parcial)}", stdin=datos)
    _ssh(f"mv -f {shlex.quote(parcial)} {shlex.quote(NAS_FACTURAS + '/registro_facturas.xlsx')}")
    print(f"[facturas] índice actualizado ({len(filas)} comprobantes)")


# ==========================================
def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--whatsapp", action="store_true")
    ap.add_argument("--correo", action="store_true")
    ap.add_argument("--simular", action="store_true")
    ap.add_argument("--indice", action="store_true")
    ap.add_argument("--leer")
    a = ap.parse_args()

    if a.leer:
        with open(a.leer, "rb") as f:
            datos = f.read()
        for nombre, b, ext in expandir(os.path.basename(a.leer), datos):
            d = leer_xml(b) if ext == "xml" else leer_con_haiku(b, ext)
            d = limpiar_datos(d) if d and d.get("es_comprobante") else d
            print(nombre, json.dumps(d, default=str, ensure_ascii=False, indent=2))
            if d and d.get("es_comprobante"):
                print("problemas:", problemas(d) or "ninguno")
        return 0

    lock = open(LOCK, "w")
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        return 0  # otra corrida en marcha (p. ej. el correo tarda): esta se salta

    asegurar_tablas()
    cambios = False
    if a.whatsapp:
        cambios |= bool(procesar_whatsapp())
    if a.correo and os.getenv("GMAIL_USER2"):
        try:
            cambios |= bool(procesar_correo2(a.simular))
            if not a.simular:
                preguntar_pendientes()
        except Exception as e:
            print(f"[compras] cuenta 2: {e}")
    if a.correo:
        try:
            cambios |= bool(procesar_correo(a.simular))
        except Exception as e:
            print(f"[facturas] correo: {e}")
            if "faltan GMAIL" not in str(e):
                ref = f"error-correo-{date.today()}"
                if not ya_visto("correo", ref):
                    marcar_visto("correo", ref, str(e))
                    avisar(f"⚠️ No pude revisar el correo de facturas: {str(e)[:200]}")
    if cambios or a.indice:
        generar_indice()
    return 0


if __name__ == "__main__":
    sys.exit(main())
