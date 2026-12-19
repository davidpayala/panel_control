"""
rastreo_shalom.py — Sigue los envíos Shalom en shalom.com.pe/rastrea (N° de orden + código).

Todos los días a las 8 am y 5 pm (algunas agencias atienden los domingos):
  · En origen / En tránsito → solo se anota.
  · En destino  → se avisa al cliente por WhatsApp que ya puede recogerlo (agencia, dirección, clave,
                  y, solo si es contraentrega, el monto y el plazo de 4 días). Una sola vez.
  · Entregado   → se le agradece la compra (mismo mensaje y pedido de reseña de rutina_postventa.py) y el
                  cliente pasa a «Sin empezar» con deuda 0. Una sola vez.

Envíos que sigue: las guías enviadas al cliente (guias_agencia) y los registrados desde el panel
(shalom_registros), de los últimos 30 días. Tabla: shalom_rastreo.
Los clientes que tienen un envío en seguimiento ya no reciben el agradecimiento «por días» de rutina_postventa.

Uso:
    python rastreo_shalom.py              # revisa y avisa (lo que corre el cron)
    python rastreo_shalom.py --simular    # revisa y muestra qué haría, sin enviar mensajes ni cambiar estados
    python rastreo_shalom.py --consultar 107209743 K7MH   # solo consulta un envío
"""
import argparse
import fcntl
import os
import re
import sys
import time
from datetime import datetime

from dotenv import load_dotenv
from sqlalchemy import text

_raiz = os.path.dirname(os.path.abspath(__file__))
load_dotenv(os.path.join(_raiz, ".env"))
sys.path.insert(0, _raiz)

from database import engine

URL = "https://shalom.com.pe/rastrea"
LOCK = os.path.expanduser("~/.rastreo_shalom.lock")
LIBS_EXTRA = os.path.expanduser("~/libs_extra/x/usr/lib/x86_64-linux-gnu")
USER_AGENT = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
              "(KHTML, like Gecko) Chrome/140.0.0.0 Safari/537.36")
ESTADOS = ["En origen", "En tránsito", "En destino", "Entregado"]
DIAS_SEGUIMIENTO = 30


def asegurar_tabla():
    with engine.begin() as conn:
        conn.execute(text("""
            CREATE TABLE IF NOT EXISTS shalom_rastreo (
                nro_orden TEXT PRIMARY KEY,
                codigo TEXT NOT NULL,
                id_venta INTEGER,
                id_cliente INTEGER,
                estado TEXT,                 -- En origen / En tránsito / En destino / Entregado / error
                detalle TEXT,                -- texto que muestra Shalom («Está listo para su recojo.»)
                desde TEXT,                  -- «Desde el 09/12/26 a las 10:16»
                consultas INTEGER DEFAULT 0,
                actualizado TIMESTAMP,
                aviso_destino TIMESTAMP,     -- cuándo se avisó al cliente que llegó
                agradecido TIMESTAMP,        -- cuándo se le agradeció la compra
                creado TIMESTAMP DEFAULT NOW()
            )
        """))
        conn.execute(text("ALTER TABLE shalom_rastreo ADD COLUMN IF NOT EXISTS alerta_codigo TIMESTAMP"))
        for col, tipo in (("pago_estado", "TEXT"), ("pago_monto", "NUMERIC"), ("pago_fecha", "TEXT"), ("pago_revisado", "TIMESTAMP")):
            conn.execute(text(f"ALTER TABLE shalom_rastreo ADD COLUMN IF NOT EXISTS {col} {tipo}"))


def sincronizar_envios():
    """Agrega a shalom_rastreo los envíos nuevos con N° de orden y código."""
    with engine.begin() as conn:
        conn.execute(text(f"""
            INSERT INTO shalom_rastreo (nro_orden, codigo, id_venta, id_cliente)
            SELECT DISTINCT ON (nro_orden) nro_orden, codigo, id_venta, id_cliente FROM (
                SELECT g.nro_orden, g.codigo, g.id_venta, g.id_cliente, g.enviado AS fecha
                FROM guias_agencia g
                WHERE g.estado = 'enviada' AND g.nro_orden IS NOT NULL AND g.codigo IS NOT NULL
                  AND g.enviado > NOW() - INTERVAL '{DIAS_SEGUIMIENTO} days'
                UNION ALL
                SELECT r.nro_orden, r.codigo, r.id_venta, v.id_cliente, r.actualizado
                FROM shalom_registros r JOIN ventas v ON v.id_venta = r.id_venta
                WHERE r.estado = 'registrado' AND r.nro_orden IS NOT NULL AND r.codigo IS NOT NULL
                  AND r.actualizado > NOW() - INTERVAL '{DIAS_SEGUIMIENTO} days'
            ) x ORDER BY nro_orden, fecha DESC
            ON CONFLICT (nro_orden) DO NOTHING
        """))


def pendientes():
    with engine.connect() as conn:
        return [dict(r) for r in conn.execute(text(f"""
            SELECT r.*, c.nombre_corto, c.nombre_ia
            FROM shalom_rastreo r LEFT JOIN clientes c ON c.id_cliente = r.id_cliente
            WHERE r.agradecido IS NULL AND r.creado > NOW() - INTERVAL '{DIAS_SEGUIMIENTO + 15} days'
            ORDER BY r.creado
        """)).mappings().fetchall()]


# ==========================================
# Consulta en shalom.com.pe/rastrea
# ==========================================
def _lineas(texto):
    t = texto[texto.find("Buscar"):] if "Buscar" in texto else texto
    return [x.strip() for x in t.splitlines() if x.strip()]


def interpretar(texto):
    """De lo que muestra la página saca (estado, detalle, desde). El estado real es la línea justo
    después de «Buscar» (antes de eso la página muestra un momento solo la línea de etapas)."""
    lineas = _lineas(texto)
    if "no se encontr" in texto.lower():
        return "error", "Shalom: no se encontró la orden de servicio (revisar N° de orden y código)", None
    if len(lineas) < 2 or lineas[1] not in ESTADOS:
        return "error", "sin resultado de Shalom", None
    estado = lineas[1]
    detalle = lineas[2] if len(lineas) > 2 and not lineas[2].startswith("N° DE ORDEN") else ""
    desde = next((x for x in lineas if x.lower().startswith("desde el")), None)
    return estado, detalle, desde


class Rastreador:
    def __init__(self, pw):
        self.browser = pw.chromium.launch()
        self.p = self.browser.new_page(user_agent=USER_AGENT, viewport={"width": 1366, "height": 1000}, locale="es-PE")

    def consultar(self, nro, codigo, intentos=2):
        """Consulta con un reintento: a veces la página o el reCAPTCHA de Shalom tardan."""
        for i in range(intentos):
            res = self._consultar(nro, codigo)
            if res[0] != "error" or "no se encontr" in res[1].lower() or i == intentos - 1:
                return res
            self.p.wait_for_timeout(5000)
        return res

    # Lee el resultado del DOM: cada etapa cumplida de la línea (En origen → En tránsito → En destino → Entregado)
    # tiene un ícono ✔ (svg); el título rojo es el aviso que muestra Shalom («En destino», «Demora de envíos»…).
    _JS = r"""() => {
      const pasos = [...document.querySelectorAll('div.flex.justify-between.items-center.mt-5 > *')]
          .filter(e => e.offsetParent).map(e => [(e.innerText || '').trim(), e.querySelectorAll('svg').length > 0]);
      const titulo = [...document.querySelectorAll('[class*=text-red-color-sidebar]')]
          .filter(e => e.offsetParent && e.innerText.trim() && !/regístrate|iniciar/i.test(e.innerText)).map(e => e.innerText.trim())[0] || '';
      const desc = [...document.querySelectorAll('p[class*=text-silver-title]')].filter(e => e.offsetParent)
          .map(e => e.innerText.trim()).filter(Boolean)[0] || '';
      const cuerpo = document.body.innerText;
      const desde = (cuerpo.match(/Desde el [^\n]+/) || [''])[0];
      return {pasos, titulo, desc, desde, noexiste: /no se encontr/i.test(cuerpo)};
    }"""

    def _consultar(self, nro, codigo):
        p = self.p
        p.goto(URL, timeout=90000)
        p.get_by_placeholder("N° de Orden").wait_for(timeout=60000)
        p.wait_for_timeout(1500)
        p.get_by_placeholder("N° de Orden").fill(str(nro))
        p.get_by_placeholder("Código de Orden").fill(str(codigo))
        p.get_by_role("button", name="Buscar").click()
        r, visto = None, None
        for _ in range(60):                      # la búsqueda pasa por reCAPTCHA y tarda unos segundos
            p.wait_for_timeout(750)
            r = p.evaluate(self._JS)
            if r["noexiste"]:
                return "error", "Shalom: no se encontró la orden de servicio (revisar N° de orden y código)", None
            if r["pasos"]:
                visto = visto or time.time()
                if r["titulo"] or time.time() - visto > 15:  # el resultado final trae título; antes hay un estado intermedio
                    break
        if not r or not r["pasos"]:
            return "error", "sin resultado de Shalom", None
        cumplidas = [t for t, ok in r["pasos"] if ok and t in ESTADOS]
        estado = cumplidas[-1] if cumplidas else "En origen"
        detalle = " · ".join(x for x in (r["titulo"] if r["titulo"] != estado else "", r["desc"]) if x)
        return estado, detalle, (r["desde"] or None)

    URL_PAGO = "https://shalom.com.pe/pagalo/web"

    def consultar_pago(self, nro, codigo):
        """Página «Págalo» de Shalom. Devuelve ('pendiente', monto, fecha_emisión) / ('pagado', None, fecha_pago)
        / ('error', mensaje, None)."""
        p = self.p
        p.goto(self.URL_PAGO, timeout=90000)
        p.get_by_placeholder("N° de Orden").wait_for(timeout=60000)
        p.wait_for_timeout(1500)
        p.get_by_placeholder("N° de Orden").fill(str(nro))
        p.get_by_placeholder("Código de Orden").fill(str(codigo))
        p.get_by_role("button", name="Buscar").click()
        texto = ""
        for _ in range(40):
            p.wait_for_timeout(750)
            texto = p.locator("body").inner_text()
            t = texto.lower()
            if "pagos pendientes" in t or "no registra" in t or "no se encontr" in t:
                break
        t = texto.lower()
        if "pagos pendientes" in t:
            m = re.search(r"Total:\s*S/\s*([0-9]+(?:[.,][0-9]+)?)", texto)
            f = re.search(r"(\d{4}-\d{2}-\d{2}) \d{2}:\d{2}", texto)
            return "pendiente", float(m.group(1).replace(",", ".")) if m else None, f.group(1) if f else None
        if "no registra" in t and "deuda" in t:
            f = re.search(r"Fecha\s*\n\s*(\d{4}-\d{2}-\d{2})", texto)
            return "pagado", None, f.group(1) if f else None
        if "no se encontr" in t:
            return "error", "Shalom no encontró la orden en Págalo", None
        return "error", "Págalo no respondió", None

    def cerrar(self):
        try:
            self.browser.close()
        except Exception:
            pass


# ==========================================
# Mensajes
# ==========================================
def _monto(x):
    x = float(x or 0)
    return f"{x:.0f}" if abs(x - round(x)) < 0.005 else f"{x:.2f}"


def datos_envio(conn, r):
    """Agencia de destino, clave y monto a cobrar del envío."""
    v = conn.execute(text("SELECT clave_seguridad FROM ventas WHERE id_venta = :v"), {"v": r["id_venta"]}).fetchone()
    cobro = conn.execute(text("""
        SELECT COALESCE((SELECT monto_cobro FROM guias_agencia WHERE nro_orden = :n ORDER BY id DESC LIMIT 1),
                        (SELECT cobro FROM shalom_registros WHERE nro_orden = :n AND estado = 'registrado' ORDER BY id DESC LIMIT 1), 0)
    """), {"n": r["nro_orden"]}).scalar()
    destino = conn.execute(text("""
        SELECT COALESCE((SELECT destino FROM shalom_registros WHERE nro_orden = :n AND estado = 'registrado' ORDER BY id DESC LIMIT 1),
                        (SELECT d.shalom_destino FROM direcciones d WHERE d.id_cliente = :c AND d.activo
                         ORDER BY d.es_principal DESC, d.id_direccion DESC LIMIT 1))
    """), {"n": r["nro_orden"], "c": r["id_cliente"]}).scalar()
    agencia = None
    if destino:
        base = destino.replace(" - AEREO", "")
        agencia = conn.execute(text("SELECT lugar, distrito, direccion, horario FROM shalom_agencias WHERE nombre = :n"),
                               {"n": base}).mappings().fetchone()
    return (v.clave_seguridad if v else None), float(cobro or 0), (dict(agencia) if agencia else None)


def mensaje_llegada(r, clave, cobro, agencia):
    nombre = (r.get("nombre_ia") or "").strip()
    saludo = f"¡Hola {nombre}! 👋" if nombre else "¡Hola! 👋"
    lugar = ""
    if agencia:
        lugar = (f" a la agencia Shalom *{' '.join(str(agencia['lugar']).split()).title()}*"
                 f" ({' '.join(str(agencia['direccion']).split()).title()})")
    texto = (f"{saludo}\n\n📦 ¡Tu pedido ya llegó{lugar}! Ya puedes ir a recogerlo.\n\n"
             f"Lleva tu *DNI*" + (f" y tu *clave de recojo: {clave}*" if clave else "") + ".")
    if cobro > 0:
        texto += f"\n💰 Recuerda que pagas *S/{_monto(cobro)}* en la agencia al recoger."
    if agencia and agencia.get("horario"):
        texto += f"\n🕒 Horario: {' '.join(str(agencia['horario']).split()).capitalize()}."
    if cobro > 0:      # el plazo de 4 días solo aplica a la contraentrega
        texto += "\n\n⏳ Tienes *4 días* para retirarlo; pasado ese plazo el paquete regresa a nuestro almacén."
    texto += f"\n\nN° de orden: {r['nro_orden']}"
    return texto


def destino_whatsapp(conn, id_cliente):
    import guias_shalom
    return guias_shalom.destino_cliente(conn, id_cliente)


ORIGEN_BOT = "SHALOM"   # mensajes.origen_bot admite 10 caracteres (los otros bots usan Z1, G2…)


def registrar_saliente(conn, id_cliente, telefono, contenido, linea, origen=ORIGEN_BOT):
    """Deja el mensaje en el chat del panel. Si falla, no impide guardar que ya se envió
    (si no, el próximo turno lo volvería a mandar)."""
    try:
        with conn.begin_nested():
            conn.execute(text("""
                INSERT INTO mensajes (id_cliente, telefono, tipo, contenido, fecha, leido, session_name, origen_bot)
                VALUES (:idc, :t, 'SALIENTE_BOT', :c, NOW(), TRUE, :s, :o)
            """), {"idc": id_cliente, "t": telefono, "c": contenido, "s": linea, "o": (origen or ORIGEN_BOT)[:10]})
    except Exception as e:
        print(f"   ⚠️ el mensaje se envió pero no se pudo anotar en el chat del panel: {e}")


def avisar_llegada(r, simular):
    from utils import enviar_mensaje_whatsapp
    with engine.connect() as conn:
        clave, cobro, agencia = datos_envio(conn, r)
        telefono, linea = destino_whatsapp(conn, r["id_cliente"])
    texto = mensaje_llegada(r, clave, cobro, agencia)
    if simular:
        print(f"   [simulación] avisaría a {r['nombre_corto']} ({telefono}, {linea}):\n" + texto.replace("\n", "\n      "))
        return True
    if not telefono or not enviar_mensaje_whatsapp(telefono, texto, session=linea):
        print(f"   ⚠️ no se pudo avisar a {r['nombre_corto']} ({telefono})")
        return False
    with engine.begin() as conn:
        registrar_saliente(conn, r["id_cliente"], telefono, texto, linea)
        conn.execute(text("UPDATE shalom_rastreo SET aviso_destino = NOW() WHERE nro_orden = :n"), {"n": r["nro_orden"]})
        conn.execute(text("UPDATE sync_estado SET version = version + 1 WHERE id = 1"))
    return True


def agradecer(r, simular):
    """El mismo agradecimiento de rutina_postventa (con pedido de reseña) y paso a «Sin empezar»."""
    from utils import enviar_mensaje_whatsapp
    from rutina_postventa import enlaces_resena, log_mkt
    nombre = (r.get("nombre_ia") or "").strip()
    saludo = f"¡Hola {nombre}! 👋\n\n" if nombre else "¡Hola! 👋\n\n"
    texto = (f"{saludo}Esperamos que ya tengas tu pedido contigo y todo esté en perfectas condiciones. 📦✨\n"
             f"Queríamos tomar un momento para decirte: *¡Muchas gracias por tu compra y por confiar en nosotros!*\n\n"
             f"Si necesitas asistencia o tienes alguna duda, este chat siempre está abierto para ti.")
    enlaces = enlaces_resena(r["id_cliente"])
    if enlaces:
        texto += "\n\n⭐ *¿Nos regalas tu opinión?* Nos ayuda muchísimo y te toma 1 minuto:\n" + "\n".join(enlaces)
    with engine.connect() as conn:
        telefono, linea = destino_whatsapp(conn, r["id_cliente"])
    if simular:
        print(f"   [simulación] agradecería a {r['nombre_corto']} ({telefono}, {linea}) y lo pasaría a «Sin empezar»")
        return True
    if not telefono or not enviar_mensaje_whatsapp(telefono, texto, session=linea):
        print(f"   ⚠️ no se pudo agradecer a {r['nombre_corto']} ({telefono})")
        return False
    with engine.begin() as conn:
        registrar_saliente(conn, r["id_cliente"], telefono, texto, linea)
        id_etapa = conn.execute(text("SELECT id_etapa FROM etapascliente WHERE subgrupo ILIKE 'sin empezar' LIMIT 1")).scalar()
        conn.execute(text("UPDATE clientes SET estado = 'Sin empezar', id_etapa = :e WHERE id_cliente = :c"),
                     {"e": id_etapa, "c": r["id_cliente"]})
        conn.execute(text("UPDATE ventas SET pendiente_pago = '0' WHERE id_cliente = :c"), {"c": r["id_cliente"]})
        conn.execute(text("UPDATE shalom_rastreo SET agradecido = NOW() WHERE nro_orden = :n"), {"n": r["nro_orden"]})
        conn.execute(text("UPDATE sync_estado SET version = version + 1 WHERE id = 1"))
    log_mkt(f"✅ [Shalom {r['nro_orden']}] Recogido: agradecimiento a {r['nombre_corto']} y pasa a 'Sin empezar' con deuda 0.")
    return True


def avisar_codigo_malo(r):
    """Shalom a veces cambia el N° de orden / código de un envío: se avisa una vez en el grupo «Seguimiento shalom»."""
    try:
        import guias_shalom
        with engine.connect() as conn:
            gid = guias_shalom.grupo_guias(conn)
        if gid:
            guias_shalom.avisar_grupo(gid, f"⚠️ Shalom no encuentra el envío de {r.get('nombre_corto') or 'un cliente'} "
                                           f"(N° {r['nro_orden']} · código {r['codigo']}). Si Shalom cambió el código, "
                                           "actualízalo en el panel → Seguimiento → 🚚 SHALOM → Envíos en seguimiento.")
        with engine.begin() as conn:
            conn.execute(text("UPDATE shalom_rastreo SET alerta_codigo = NOW() WHERE nro_orden = :n"), {"n": r["nro_orden"]})
    except Exception as e:
        print(f"[rastreo] no se pudo avisar del código: {e}")


def actualizar_codigo(nro_viejo, nro_nuevo, codigo_nuevo, verificar=True):
    """Cambia el N° de orden / código de un envío en seguimiento (y en su guía o registro).
    Devuelve (estado, detalle, desde) de la verificación en Shalom, o None si no se verificó."""
    nro_nuevo = re.sub(r"\D", "", str(nro_nuevo or ""))
    codigo_nuevo = re.sub(r"[^A-Za-z0-9]", "", str(codigo_nuevo or "")).upper()
    if not nro_nuevo or not codigo_nuevo:
        raise ValueError("falta el N° de orden o el código")
    res = None
    if verificar:
        if os.path.isdir(LIBS_EXTRA):
            os.environ["LD_LIBRARY_PATH"] = LIBS_EXTRA + (":" + os.environ["LD_LIBRARY_PATH"] if os.environ.get("LD_LIBRARY_PATH") else "")
        from playwright.sync_api import sync_playwright
        with sync_playwright() as pw:
            rz = Rastreador(pw)
            try:
                res = rz.consultar(nro_nuevo, codigo_nuevo)
            finally:
                rz.cerrar()
        if res[0] == "error":
            return res               # no se guarda un código que Shalom no reconoce
    with engine.begin() as conn:
        if nro_nuevo != nro_viejo and conn.execute(text("SELECT 1 FROM shalom_rastreo WHERE nro_orden = :n"), {"n": nro_nuevo}).scalar():
            conn.execute(text("DELETE FROM shalom_rastreo WHERE nro_orden = :n"), {"n": nro_nuevo})
        conn.execute(text("""
            UPDATE shalom_rastreo SET nro_orden = :n, codigo = :c, alerta_codigo = NULL,
                   estado = :e, detalle = :d, desde = :ds, actualizado = NOW()
            WHERE nro_orden = :v
        """), {"n": nro_nuevo, "c": codigo_nuevo, "v": nro_viejo, "e": res[0] if res else None,
               "d": res[1] if res else None, "ds": res[2] if res else None})
        conn.execute(text("UPDATE guias_agencia SET nro_orden = :n, codigo = :c WHERE nro_orden = :v"),
                     {"n": nro_nuevo, "c": codigo_nuevo, "v": nro_viejo})
        conn.execute(text("UPDATE shalom_registros SET nro_orden = :n, codigo = :c WHERE nro_orden = :v"),
                     {"n": nro_nuevo, "c": codigo_nuevo, "v": nro_viejo})
    return res


# ==========================================
# Proceso
# ==========================================
def revisar_pagos(simular=False):
    """Consulta «Págalo» los envíos aún no pagados (incluidos los ya entregados) y, si hay pendientes, avisa
    en el grupo «Seguimiento shalom» en cada revisión hasta que se paguen."""
    with engine.connect() as conn:
        lista = [dict(r) for r in conn.execute(text(f"""
            SELECT r.nro_orden, r.codigo, r.pago_estado, c.nombre_corto
            FROM shalom_rastreo r LEFT JOIN clientes c ON c.id_cliente = r.id_cliente
            WHERE r.pago_estado IS DISTINCT FROM 'pagado' AND r.creado > NOW() - INTERVAL '{DIAS_SEGUIMIENTO + 15} days'
            ORDER BY r.creado
        """)).mappings().fetchall()]
    if not lista:
        return
    pendientes, sin_confirmar = [], False
    for intento in range(3):      # el navegador a veces se cae (servidor inestable): se reintenta
        try:
            pendientes = _consultar_pagos(lista)
            break
        except Exception as e:
            print(f"[rastreo] intento {intento + 1} de revisar pagos falló: {type(e).__name__}: {str(e)[:200]}")
            time.sleep(30)
    else:
        # no se pudo entrar a Shalom: se avisa igual con lo último que se sabe (lo no pagado)
        sin_confirmar = True
        pendientes = [(r, None, None) for r in lista]
    _avisar_pagos(pendientes, simular, sin_confirmar)


def _consultar_pagos(lista):
    if os.path.isdir(LIBS_EXTRA) and LIBS_EXTRA not in os.environ.get("LD_LIBRARY_PATH", ""):
        os.environ["LD_LIBRARY_PATH"] = LIBS_EXTRA + (":" + os.environ["LD_LIBRARY_PATH"] if os.environ.get("LD_LIBRARY_PATH") else "")
    from playwright.sync_api import sync_playwright
    pendientes = []
    with sync_playwright() as pw:
        rz = Rastreador(pw)
        try:
            for r in lista:
                try:
                    estado, monto, fecha = rz.consultar_pago(r["nro_orden"], r["codigo"])
                except Exception as e:
                    estado, monto, fecha = "error", f"{type(e).__name__}", None
                print(f" 💳 {r['nombre_corto']} · {r['nro_orden']}: {estado} {monto if estado == 'pendiente' else ''} {fecha or ''}")
                with engine.begin() as conn:
                    conn.execute(text("""UPDATE shalom_rastreo SET pago_estado = :e, pago_monto = :m, pago_fecha = COALESCE(:f, pago_fecha),
                                         pago_revisado = NOW() WHERE nro_orden = :n"""),
                                 {"e": estado, "m": monto if estado == "pendiente" else None, "f": fecha, "n": r["nro_orden"]})
                    if estado == "pagado":       # sale solo de «Por pagar en Shalom» del panel
                        conn.execute(text("UPDATE guias_agencia SET pagado_shalom = TRUE WHERE nro_orden = :n"), {"n": r["nro_orden"]})
                if estado == "pendiente":
                    pendientes.append((r, monto, fecha))
                time.sleep(3)
        finally:
            rz.cerrar()
    return pendientes


def _avisar_pagos(pendientes, simular=False, sin_confirmar=False):
    if not pendientes:
        return
    lineas = []
    for r, monto, fecha in pendientes:
        f = f" · emitido {fecha[8:10]}/{fecha[5:7]}" if fecha else ""
        lineas.append(f"• {r['nombre_corto'] or '—'} — N° {r['nro_orden']} · código {r['codigo']} · "
                      f"{'S/ ' + format(monto, '.2f') if monto is not None else 'monto ?'}{f}")
    total = sum(m for _, m, _ in pendientes if m)
    aviso = (f"⚠️💳 Envíos Shalom SIN PAGAR ({len(pendientes)}" + (f" · total S/ {total:.2f}" if total else "") + "):\n"
             + "\n".join(lineas) + "\n\nPágalos en shalom.com.pe/pagalo (N° de orden + código). Este aviso se repite "
             "en cada revisión (8 am y 5 pm) hasta que estén pagados.")
    if sin_confirmar:
        aviso = aviso.replace("SIN PAGAR (", "posiblemente SIN PAGAR (", 1) + (
            "\n\n⚠️ Ahora no pude entrar a Shalom para confirmarlo (falló el navegador); es lo último que sé. "
            "Si ya pagaste alguno, se quitará en la próxima revisión.")
    print(aviso)
    if simular:
        return
    try:
        import guias_shalom
        with engine.connect() as conn:
            gid = guias_shalom.grupo_guias(conn)
        if gid:
            guias_shalom.avisar_grupo(gid, aviso)
    except Exception as e:
        print(f"[rastreo] no se pudo avisar de los pagos: {e}")


def revisar(simular=False):
    asegurar_tabla()
    sincronizar_envios()
    lista = pendientes()
    print(f"[rastreo] {datetime.now():%d/%m %H:%M} · envíos en seguimiento: {len(lista)}")
    if os.path.isdir(LIBS_EXTRA):
        os.environ["LD_LIBRARY_PATH"] = LIBS_EXTRA + (":" + os.environ["LD_LIBRARY_PATH"] if os.environ.get("LD_LIBRARY_PATH") else "")
    from playwright.sync_api import sync_playwright
    resumen = {"llegaron": 0, "recogidos": 0, "errores": 0}
    if not lista:
        revisar_pagos(simular)
        return
    with sync_playwright() as pw:
        rz = Rastreador(pw)
        try:
            for r in lista:
                try:
                    estado, detalle, desde = rz.consultar(r["nro_orden"], r["codigo"])
                except Exception as e:
                    estado, detalle, desde = "error", f"{type(e).__name__}: {str(e).splitlines()[0][:150]}", None
                print(f" · {r['nombre_corto']} · {r['nro_orden']}: {estado} {detalle or ''} {desde or ''}")
                with engine.begin() as conn:
                    conn.execute(text("""
                        UPDATE shalom_rastreo SET estado = :e, detalle = :d, desde = COALESCE(:ds, desde),
                               consultas = consultas + 1, actualizado = NOW() WHERE nro_orden = :n
                    """), {"e": estado, "d": detalle, "ds": desde, "n": r["nro_orden"]})
                try:
                    accion = None
                    if estado == "error":
                        resumen["errores"] += 1
                        if "no se encontr" in (detalle or "").lower() and not r.get("alerta_codigo") and not simular:
                            avisar_codigo_malo(r)
                    elif estado == "Entregado" and r["id_cliente"]:
                        if agradecer(r, simular):
                            resumen["recogidos"] += 1
                    elif estado == "En destino" and r["id_cliente"] and not r["aviso_destino"]:
                        if avisar_llegada(r, simular):
                            resumen["llegaron"] += 1
                except Exception as e:
                    resumen["errores"] += 1
                    print(f"   ❌ error con {r.get('nombre_corto')} ({r['nro_orden']}): {type(e).__name__}: {str(e).splitlines()[0][:200]}")
                time.sleep(4)
        finally:
            rz.cerrar()
    print(f"[rastreo] avisos de llegada: {resumen['llegaron']} · agradecimientos: {resumen['recogidos']} · errores: {resumen['errores']}")
    revisar_pagos(simular)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--simular", action="store_true")
    ap.add_argument("--consultar", nargs=2, metavar=("NRO", "CODIGO"))
    ap.add_argument("--actualizar", nargs=3, metavar=("NRO_VIEJO", "NRO_NUEVO", "CODIGO_NUEVO"),
                    help="cambia el N° de orden / código de un envío en seguimiento (verificándolo en Shalom)")
    a = ap.parse_args()
    if a.actualizar:
        asegurar_tabla()
        print(actualizar_codigo(*a.actualizar))
    elif a.consultar:
        if os.path.isdir(LIBS_EXTRA):
            os.environ["LD_LIBRARY_PATH"] = LIBS_EXTRA
        from playwright.sync_api import sync_playwright
        with sync_playwright() as pw:
            rz = Rastreador(pw)
            try:
                print(rz.consultar(*a.consultar))
            finally:
                rz.cerrar()
    else:
        with open(LOCK, "w") as candado:
            fcntl.flock(candado, fcntl.LOCK_EX | fcntl.LOCK_NB)
            revisar(simular=a.simular)
