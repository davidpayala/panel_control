"""🛵 Salida diaria de E-service: los pedidos que informaste en el grupo pasan a «En camino» a las 11:30
(pedido del usuario el 18-dic-2026: el motorizado recoge los paquetes a esa hora).

De dónde sale la lista: nuestros mensajes en el grupo «K&M Ventas Virtuales Sac - E-service» (David 986203398 o la
línea principal) con bloques «*Pedido N* … *Telf:* …». La fecha de salida:
  · «*Fecha dd/mm/aaaa*» en el mensaje → esa fecha;
  · si no la trae: «hoy» → ese día; «mañana» → el día siguiente; si no dice nada, enviado antes de las 11:30 → ese
    mismo día (p. ej. «Enviamos un 4to pedido» a las 10:06), después → el día siguiente.
Una lista puede llegar en varias partes (lista de la noche + «agregar este también») o repetida con una corrección:
se juntan por teléfono. Lo que se escribe sin bloque (quitar un pedido, «envíen hoy el reprogramado de Socorro») lo
interpreta Claude Haiku a las 11:30, solo para quitar o añadir pedidos ya conocidos.

  · Cada 15 min (desde eservice.py): los pedidos de las listas quedan «programado» para su fecha (envios_moto).
  · 11:30 (cron, y también cualquier corrida posterior del mismo día): envios_moto → en_ruta y el cliente → «En camino»
    (etapa 3) si estaba en etapa 2 (Venta…). Al cliente le llega por WhatsApp un recordatorio de que su pedido se
    entrega hoy, con el monto a pagar (una vez por venta y día; desde el 19-dic). Resumen en «Revisión Eservice», con lo que no se pudo vincular.

Uso:
  eservice_salida.py                 programa lo nuevo y, si ya son las 11:30, pasa a «En camino» lo de hoy
  eservice_salida.py --ver [FECHA]   muestra la lista detectada para la fecha (sin cambiar nada)
"""
import argparse
import datetime as dt
import json
import re

from sqlalchemy import text

from database import engine

HORA_SALIDA = dt.time(11, 30)
NOS_TELS = ('51986203398', '51941380271')       # David y la línea principal
DESDE = dt.date(2026, 12, 18)                     # no se tocan pedidos de días anteriores a la puesta en marcha
ESTADO_CLIENTE = 'En camino'

RE_BLOQUE = re.compile(r'\*?\s*Pedido\s*\d+\s*\*?', re.I)
RE_FECHA = re.compile(r'Fecha\W{0,3}(\d{1,2})/(\d{1,2})/(\d{2,4})', re.I)


def _campo(bloque, nombre):
    m = re.search(rf'\*?{nombre}\s*:?\*?\s*:?\s*(.*)', bloque, re.I)
    return m.group(1).strip() if m else ''


def _tel9(x):
    d = re.sub(r'\D', '', x or '')
    return d[-9:] if len(d) >= 9 else None


def es_nuestro(m):
    return (m.participante_tel or '') in NOS_TELS or (m.tipo == 'SALIENTE' and not m.participante_tel)


def fecha_salida(m):
    t = (m.contenido or '').lower()
    f = RE_FECHA.search(m.contenido or '')
    if f:
        d, mes, a = (int(x) for x in f.groups())
        try:
            return dt.date(a + 2000 if a < 100 else a, mes, d)
        except ValueError:
            pass
    dia = m.fecha.date()
    if re.search(r'\bhoy\b', t):
        return dia
    if 'mañana' in t or 'manana' in t:
        return dia if m.fecha.time() < dt.time(4) else dia + dt.timedelta(days=1)
    return dia if m.fecha.time() < HORA_SALIDA else dia + dt.timedelta(days=1)


def pedidos_de(m):
    """[{telefono, recibe, distrito, cobrar}] de los bloques «*Pedido N*» del mensaje."""
    partes = RE_BLOQUE.split(m.contenido or '')[1:]
    out = []
    for b in partes:
        tel = _tel9(_campo(b, 'Telf'))
        if tel:
            out.append({'telefono': tel, 'recibe': _campo(b, 'Recibe'), 'distrito': _campo(b, 'Distrito'),
                        'cobrar': _campo(b, 'Cobrar'), 'id_mensaje': m.id_mensaje, 'enviado': m.fecha})
    return out


def _grupo(c):
    import eservice
    return eservice.grupo_id(c, eservice.NOMBRE_GRUPO) or '120363214414129932@g.us'


def mensajes_nuestros(desde):
    with engine.connect() as c:
        return c.execute(text("""SELECT id_mensaje, fecha, tipo, participante_tel, contenido FROM mensajes_grupo
            WHERE grupo_id = :g AND fecha >= :d AND contenido IS NOT NULL ORDER BY fecha, id_mensaje"""),
            {'g': _grupo(c), 'd': desde}).fetchall()


def lista(fecha, msgs=None):
    """Pedidos informados para `fecha` (por teléfono; la última versión manda) y los mensajes sueltos de esa ventana."""
    if msgs is None:
        msgs = mensajes_nuestros(fecha - dt.timedelta(days=3))
    pedidos, sueltos = {}, []
    inicio = dt.datetime.combine(fecha - dt.timedelta(days=1), HORA_SALIDA)
    fin = dt.datetime.combine(fecha, HORA_SALIDA)
    for m in msgs:
        if not es_nuestro(m):
            continue
        ps = pedidos_de(m)
        if ps:
            if fecha_salida(m) == fecha:
                for p in ps:
                    pedidos[p['telefono']] = p
        elif inicio <= m.fecha <= fin and len(m.contenido.strip()) > 3:
            sueltos.append(m)
    return pedidos, sueltos


# ------------------------------------------------------------------ vínculo con la venta
def venta_de(c, tel, fecha):
    """Venta más reciente del cliente con ese teléfono (o con ese teléfono de quien recibe), no por agencia."""
    return c.execute(text("""
        WITH cli AS (
            SELECT id_cliente FROM telefonoscliente WHERE RIGHT(regexp_replace(telefono, '\\D', '', 'g'), 9) = :t
            UNION SELECT id_cliente FROM clientes WHERE RIGHT(regexp_replace(telefono, '\\D', '', 'g'), 9) = :t
            UNION SELECT id_cliente FROM direcciones WHERE RIGHT(regexp_replace(telefono_receptor, '\\D', '', 'g'), 9) = :t)
        SELECT v.id_venta, v.id_cliente, cl.nombre_corto, cl.estado, e.grupo, em.estado AS est_envio, em.courier
        FROM ventas v JOIN cli USING (id_cliente) JOIN clientes cl ON cl.id_cliente = v.id_cliente
        LEFT JOIN etapascliente e ON e.id_etapa = cl.id_etapa
        LEFT JOIN envios_moto em ON em.id_venta = v.id_venta
        WHERE NOT COALESCE(v.anulado, FALSE) AND v.fecha_venta::date BETWEEN :f - 20 AND :f
          AND COALESCE(v.tipo_envio, '') NOT ILIKE '%agencia%'
        ORDER BY (em.courier = 'ESERVICE' AND em.estado NOT IN ('entregado', 'devuelto')) DESC NULLS LAST,
                 (em.estado IS NULL OR em.estado NOT IN ('entregado', 'devuelto')) DESC, v.fecha_venta DESC
        LIMIT 1"""), {'t': tel, 'f': fecha}).fetchone()


def programar_desde_grupo():
    """Cada corrida: los pedidos de las listas (fecha de hoy en adelante) quedan «programado» en envios_moto."""
    import envios_moto
    envios_moto.asegurar_tabla()
    hoy = dt.date.today()
    msgs = mensajes_nuestros(hoy - dt.timedelta(days=2))
    fechas = {fecha_salida(m) for m in msgs if es_nuestro(m) and pedidos_de(m)}
    n = 0
    with engine.begin() as c:
        for f in sorted(x for x in fechas if x >= max(hoy, DESDE)):
            pedidos, _ = lista(f, msgs)
            for p in pedidos.values():
                v = venta_de(c, p['telefono'], f)
                if not v:
                    continue
                n += c.execute(text("""INSERT INTO envios_moto (id_venta, courier, estado, fecha_programada, envio_paga, costo_servicio, notas)
                    VALUES (:v, 'ESERVICE', 'programado', :f, 'tienda', 10, 'programado por la lista del grupo E-service')
                    ON CONFLICT (id_venta) DO UPDATE SET courier='ESERVICE', estado='programado', fecha_programada=:f,
                        envio_paga = CASE WHEN envios_moto.courier = 'ESERVICE' THEN envios_moto.envio_paga ELSE 'tienda' END,
                        costo_servicio = CASE WHEN envios_moto.courier = 'ESERVICE' THEN envios_moto.costo_servicio ELSE 10 END,
                        actualizado=NOW()
                    WHERE envios_moto.estado IN ('por_programar', 'programado', 'no_entregado', 'reprogramado')
                      AND (envios_moto.estado <> 'programado' OR envios_moto.fecha_programada IS DISTINCT FROM :f
                           OR envios_moto.courier <> 'ESERVICE')"""), {'v': v.id_venta, 'f': f}).rowcount
    return n


# ------------------------------------------------------------------ ajustes en texto libre (Haiku)
PROMPT_AJUSTES = """Somos una tienda. Estos son NUESTROS mensajes al grupo de WhatsApp del courier E-service entre
la lista de pedidos y la salida del motorizado del {fecha}. Los pedidos ya informados para ese día son:
{pedidos}

Mensajes (sin las listas):
{mensajes}

¿Alguno de estos mensajes QUITA un pedido de la salida del {fecha} (cancelado, ya no enviar, se posterga) o AÑADE
un pedido que no está en la lista (por ejemplo «envíen hoy el reprogramado de Socorro»)? Ignora saludos,
correcciones de cobro y preguntas. Responde SOLO un JSON, sin texto extra:
{{{{"quitar": [{{{{"telefono": "9 dígitos o null", "nombre": "nombre o null"}}}}],
  "agregar": [{{{{"telefono": "9 dígitos o null", "nombre": "nombre o null"}}}}]}}}}"""


def ajustes_texto(fecha, pedidos, sueltos):
    if not sueltos:
        return {'quitar': [], 'agregar': []}
    import eservice
    ped = '\n'.join(f"- {p['recibe']} ({p['telefono']}, {p['distrito']})" for p in pedidos.values()) or '(ninguno)'
    txt = '\n'.join(f"[{m.fecha:%d-%m %H:%M}] {m.contenido.strip()[:400]}" for m in sueltos)
    llaves = lambda x: x.replace('{', '{{').replace('}', '}}')     # eservice.haiku vuelve a hacer .format()
    prompt = PROMPT_AJUSTES.format(fecha=f'{fecha:%d-%m}', pedidos=llaves(ped), mensajes=llaves(txt))
    try:
        r = eservice.haiku(prompt, [], timeout=180)
        return {'quitar': r.get('quitar') or [], 'agregar': r.get('agregar') or []}
    except Exception as ex:
        eservice.log('⚠️ salida: Haiku no pudo leer los mensajes sueltos:', ex)
        return {'quitar': [], 'agregar': [], 'error': str(ex)}


def _coincide(p, x):
    t = _tel9(x.get('telefono'))
    if t:
        return p['telefono'] == t
    n = (x.get('nombre') or '').strip().lower()
    return bool(n) and n.split()[0] in (p.get('recibe') or '').lower()


def _buscar_por_nombre(c, nombre, fecha):
    """Pedido E-service pendiente (no entregado / reprogramado / programado) cuyo cliente o receptor tiene ese nombre."""
    n = (nombre or '').strip().split()
    if not n:
        return None
    return c.execute(text("""SELECT DISTINCT ON (v.id_venta) v.id_venta, v.id_cliente, cl.nombre_corto,
            RIGHT(regexp_replace(COALESCE(d.telefono_receptor, cl.telefono), '\\D', '', 'g'), 9) AS telefono
        FROM envios_moto em JOIN ventas v USING (id_venta) JOIN clientes cl ON cl.id_cliente = v.id_cliente
        LEFT JOIN direcciones d ON d.id_cliente = v.id_cliente AND d.activo
        WHERE em.courier = 'ESERVICE' AND em.estado IN ('no_entregado', 'reprogramado', 'programado', 'por_programar')
          AND v.fecha_venta::date >= :f - 30
          AND (cl.nombre_corto ILIKE :n OR d.nombre_receptor ILIKE :n OR cl.nombre ILIKE :n)
        ORDER BY v.id_venta DESC, d.es_principal DESC"""), {'f': fecha, 'n': f'%{n[0]}%'}).fetchall()


# ------------------------------------------------------------------ recordatorio al cliente (pedido del usuario 19-dic)
AVISO_CLIENTE_DESDE = dt.date(2026, 12, 19)
ORIGEN_BOT = 'ESERVICE'


def cobro_de(txt):
    """«S/ 55.00» → 55.0; «Pagó todo» → 0; sin dato → None."""
    t = (txt or '').lower()
    if 'pag' in t and not re.search(r'\d', t):
        return 0.0
    m = re.search(r'(\d+(?:[.,]\d+)?)', t)
    return float(m.group(1).replace(',', '.')) if m else None


def texto_recordatorio(nombre, cobro):
    t = (f"¡Hola {nombre}! 👋\n\n" if nombre else "¡Hola! 👋\n\n")
    t += ("Te recordamos que tu pedido está programado para entregarse *hoy* 📦🛵\n"
          "El motorizado se comunicará contigo antes de llegar, así que mantente atento(a) a tu celular, por favor.")
    if cobro is not None and cobro > 0:
        t += f"\n\n💵 Monto a pagar al recibir: *S/{cobro:.2f}*"
    elif cobro == 0:
        t += "\n\n✅ Tu pedido ya está pagado, solo tienes que recibirlo."
    return t + "\n\nCualquier duda, escríbenos por aquí. ¡Gracias por tu compra! 😊"


def destino_ultimo_mensaje(c, id_cliente):
    """(número o LID, línea KM/LENTES) del ÚLTIMO mensaje que nos escribió el cliente: se le responde por donde
    él habló (pedido del usuario). Si nunca escribió, el último chat que hubo con él."""
    r = c.execute(text("""SELECT telefono, session_name FROM mensajes
        WHERE id_cliente = :i AND telefono IS NOT NULL AND session_name IN ('principal', 'default')
        ORDER BY (tipo = 'ENTRANTE') DESC, fecha DESC LIMIT 1"""), {'i': id_cliente}).fetchone()
    if r:
        return r.telefono, r.session_name
    import guias_shalom
    return guias_shalom.destino_cliente(c, id_cliente)


def avisar_clientes(fecha, filas, cobros, silencioso=False):
    """Una vez por venta y fecha: WhatsApp al cliente de que su pedido se entrega hoy. Devuelve (avisados, fallidos)."""
    avisados, fallidos = [], []
    if silencioso or fecha < AVISO_CLIENTE_DESDE or fecha != dt.date.today():
        return avisados, fallidos
    from utils import enviar_mensaje_whatsapp
    for id_venta, id_cliente, nombre_lista in filas:
        clave = f'aviso_cliente:{id_venta}:{fecha}'
        with engine.connect() as c:
            if c.execute(text("SELECT 1 FROM eservice_alertas WHERE clave=:k"), {'k': clave}).first():
                continue
            cli = c.execute(text("SELECT nombre_ia, nombre_corto FROM clientes WHERE id_cliente=:i"), {'i': id_cliente}).fetchone()
            telefono, linea = destino_ultimo_mensaje(c, id_cliente)
            cobro = cobros.get(id_venta)
            if cobro is None:
                cobro = c.execute(text("SELECT NULLIF(pendiente_pago, '')::numeric FROM ventas WHERE id_venta=:v"),
                                  {'v': id_venta}).scalar()
                cobro = float(cobro) if cobro is not None else None
        nombre_vis = (cli.nombre_corto if cli else None) or nombre_lista
        texto = texto_recordatorio((cli.nombre_ia or '').strip() if cli else '', cobro)
        if not telefono or not enviar_mensaje_whatsapp(telefono, texto, session=linea):
            fallidos.append(nombre_vis)
            continue
        with engine.begin() as c:
            c.execute(text("""INSERT INTO mensajes (id_cliente, telefono, tipo, contenido, fecha, leido, session_name, origen_bot)
                VALUES (:i, :t, 'SALIENTE_BOT', :c, NOW(), TRUE, :s, :o)"""),
                      {'i': id_cliente, 't': telefono, 'c': texto, 's': linea, 'o': ORIGEN_BOT})
            c.execute(text("""INSERT INTO eservice_alertas (clave, texto, ultimo_envio, veces) VALUES (:k, :t, NOW(), 1)
                ON CONFLICT (clave) DO NOTHING"""), {'k': clave, 't': texto})
        avisados.append(nombre_vis)
    return avisados, fallidos


# ------------------------------------------------------------------ 11:30: en camino
def en_camino(fecha=None, forzar=False, silencioso=False):
    import eservice
    import envios_moto
    eservice.asegurar_tablas()
    envios_moto.asegurar_tabla()
    fecha = fecha or dt.date.today()
    if fecha < DESDE:
        return
    if not forzar and dt.datetime.now() < dt.datetime.combine(fecha, HORA_SALIDA):
        return
    pedidos, sueltos = lista(fecha)
    clave_aj = f'salida_ajustes:{fecha}'
    with engine.connect() as c:
        guardado = c.execute(text("SELECT texto FROM eservice_alertas WHERE clave=:k"), {'k': clave_aj}).scalar()
    if guardado:                                       # Haiku se consulta una sola vez por día
        aj = json.loads(guardado)
    else:
        aj = ajustes_texto(fecha, pedidos, sueltos)
        if 'error' not in aj:
            with engine.begin() as c:
                c.execute(text("""INSERT INTO eservice_alertas (clave, texto, ultimo_envio, veces) VALUES (:k, :t, NOW(), 0)
                    ON CONFLICT (clave) DO NOTHING"""), {'k': clave_aj, 't': json.dumps(aj, ensure_ascii=False)})
    if not pedidos and not aj['agregar']:
        return
    quitados = [p for p in pedidos.values() if any(_coincide(p, x) for x in aj['quitar'])]
    for p in quitados:
        pedidos.pop(p['telefono'], None)

    marcados, ya, sin_venta, otros_estados, avisar_a = [], [], [], [], []
    with engine.begin() as c:
        filas, cobros = [], {}
        for p in pedidos.values():
            v = venta_de(c, p['telefono'], fecha)
            if v:
                filas.append((p.get('recibe') or v.nombre_corto, v.id_venta, v.id_cliente))
                cobros[v.id_venta] = cobro_de(p.get('cobrar'))
            else:
                sin_venta.append(p)
        for x in aj['agregar']:
            t = _tel9(x.get('telefono'))
            v = venta_de(c, t, fecha) if t else None
            if v:
                filas.append((x.get('nombre') or v.nombre_corto, v.id_venta, v.id_cliente))
                continue
            cands = _buscar_por_nombre(c, x.get('nombre'), fecha) or []
            if len(cands) == 1:
                filas.append((cands[0].nombre_corto, cands[0].id_venta, cands[0].id_cliente))
            else:
                sin_venta.append({'recibe': x.get('nombre'), 'telefono': t or '?', 'agregado': True,
                                  'cands': len(cands)})
        for nombre, id_venta, id_cliente in filas:
            r = c.execute(text("""INSERT INTO envios_moto (id_venta, courier, estado, fecha_programada, envio_paga, costo_servicio, notas)
                VALUES (:v, 'ESERVICE', 'en_ruta', :f, 'tienda', 10, 'en camino: lista del grupo E-service')
                ON CONFLICT (id_venta) DO UPDATE SET courier='ESERVICE', estado='en_ruta', fecha_programada=:f, actualizado=NOW()
                WHERE envios_moto.estado IN ('por_programar', 'programado', 'no_entregado', 'reprogramado')"""),
                {'v': id_venta, 'f': fecha}).rowcount
            cli = c.execute(text("""UPDATE clientes SET estado=:e,
                    id_etapa = COALESCE((SELECT id_etapa FROM etapascliente WHERE LOWER(TRIM(subgrupo)) = LOWER(:e) LIMIT 1), id_etapa)
                WHERE id_cliente=:c AND id_etapa IN (SELECT id_etapa FROM etapascliente WHERE grupo ILIKE '%etapa 2%')
                RETURNING id_cliente"""), {'e': ESTADO_CLIENTE, 'c': id_cliente}).fetchone()
            est = c.execute(text("SELECT estado FROM envios_moto WHERE id_venta=:v"), {'v': id_venta}).scalar()
            if est == 'en_ruta':
                avisar_a.append((id_venta, id_cliente, nombre))
            if r or cli:
                marcados.append(nombre)
            else:
                (ya if est == 'en_ruta' else otros_estados).append(f"{nombre} ({envios_moto.ESTADOS.get(est, est)})")
        if marcados:
            c.execute(text("UPDATE sync_estado SET version = version + 1 WHERE id = 1"))
    avisados, fallidos = avisar_clientes(fecha, avisar_a, cobros, silencioso)
    eservice.log(f'salida {fecha}: {len(avisados)} clientes avisados, {len(fallidos)} avisos fallidos')
    eservice.log(f'salida {fecha}: {len(marcados)} en camino, {len(ya)} ya estaban, {len(sin_venta)} sin venta, '
                 f'{len(quitados)} quitados')
    if not (marcados or sin_venta or otros_estados or quitados or avisados or fallidos):
        return
    lineas = [f"🛵 *Salida E-service {fecha:%d-%m}* (11:30)"]
    if marcados:
        lineas.append(f"🛣️ Pasaron a *En camino* ({len(marcados)}): " + ', '.join(marcados))
    if ya:
        lineas.append("Ya estaban en camino: " + ', '.join(ya))
    if avisados:
        lineas.append(f"📲 Recordatorio de entrega hoy enviado a ({len(avisados)}): " + ', '.join(avisados))
    if fallidos:
        lineas.append("⚠️ No se pudo enviar el recordatorio a: " + ', '.join(fallidos) + ". Escríbeles a mano.")
    if quitados:
        lineas.append("➖ No se marcan (quitados en el grupo): " + ', '.join(p['recibe'] or p['telefono'] for p in quitados))
    for x in otros_estados:
        lineas.append(f"ℹ️ {x}: no se cambió")
    for p in sin_venta:
        if p.get('agregado'):
            lineas.append(f"❓ Pediste añadir a «{p['recibe']}» y no encontré su venta "
                          f"({'varias parecidas' if p['cands'] else 'ninguna pendiente'}). Márcalo a mano.")
        else:
            lineas.append(f"❓ {p['recibe']} ({p['telefono']}): no encontré su venta con ese teléfono. Márcalo a mano.")
    eservice.avisar(f'salida:{fecha}:{len(marcados)}:{len(sin_venta)}:{len(avisados)}:{len(fallidos)}', '\n'.join(lineas), silencioso=silencioso)


def procesar():
    n = programar_desde_grupo()
    if n:
        import eservice
        eservice.log(f'salida: {n} pedidos programados desde la lista del grupo')
    en_camino()


def ver(fecha):
    pedidos, sueltos = lista(fecha)
    print(f'Lista para {fecha}: {len(pedidos)} pedidos')
    with engine.connect() as c:
        for p in pedidos.values():
            v = venta_de(c, p['telefono'], fecha)
            print(f"  {p['telefono']}  {p['recibe'][:30]:30} {p['distrito'][:18]:18} cobrar {p['cobrar'][:12]:12} → "
                  + (f"venta {v.id_venta} · {v.nombre_corto} · cliente «{v.estado}» · envío {v.est_envio}" if v else 'SIN VENTA'))
    for m in sueltos:
        print(f"  (suelto {m.fecha:%d-%m %H:%M}) {m.contenido.strip()[:120]!r}")


if __name__ == '__main__':
    ap = argparse.ArgumentParser()
    ap.add_argument('--ver', nargs='?', const=str(dt.date.today()), help='fecha AAAA-MM-DD (por defecto hoy)')
    a = ap.parse_args()
    if a.ver:
        ver(dt.date.fromisoformat(a.ver))
    else:
        procesar()
