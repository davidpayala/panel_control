"""🛵 Envíos por motorizado, uno por venta (pedido del usuario el 16-dic-2026).

El courier se elige por pedido, no por dirección: el mismo cliente con los mismos datos puede ir un día por
E-service y otro, apurado, por InDriver.

  E-service : el cliente NO paga envío; el motorizado cobra el producto (contraentrega, salvo adelanto) y E-service
              liquida al final del día. El servicio (S/10 por defecto, editable: S/13 en zonas alejadas…) es costo nuestro.
  InDriver  : el producto se paga adelantado; el envío lo paga el cliente al conductor al llegar.
              Variante «incluido»: el cliente nos pagó también el envío (ventas.costo_envio) y nosotros le pagamos al
              conductor un estimado; lo que pague de más o de menos queda como costo o ganancia (costo_real).
              19-dic: lo cobrado al cliente (cobrado_cliente = ventas.costo_envio) y lo que pagamos al conductor
              (costo_servicio estimado / costo_real) se guardan aparte: casi nunca son iguales.
  Otro      : otros motorizados, casi no se usan; igual que InDriver.

Estado del pedido: por_programar → programado (fecha) → en_ruta → entregado / no_entregado / reprogramado /
devuelto. En E-service casi todo lo pone eservice.py (fichas y cuadre); en InDriver se marca a mano.
"""
import datetime as dt

from sqlalchemy import text

from database import engine

COURIERS = {'ESERVICE': '🛵 E-service', 'INDRIVER': '🚗 InDriver', 'OTRO': '🛺 Otro motorizado'}
ESTADOS = {
    'por_programar': '📝 Por programar', 'programado': '📅 Programado', 'en_ruta': '🛣️ En ruta',
    'entregado': '✅ Entregado', 'no_entregado': '⚠️ No entregado', 'reprogramado': '🔁 Reprogramado',
    'devuelto': '↩️ Devuelto',
}
FINALES = ('entregado', 'devuelto')
ENVIO_PAGA = {'tienda': 'Lo pagamos nosotros (E-service)', 'cliente': 'El cliente al conductor',
              'incluido': 'El cliente nos lo pagó (incluido en la venta)'}
TARIFAS_ESERVICE = (10.0, 13.0)    # referencia; la tarifa es editable (TARIFA_ESERVICE por defecto)
TARIFA_ESERVICE = 10.0
# ventas.tipo_envio que van por motorizado (el formulario guarda «Motorizado»; la web «🚚 Envío Lima»)
SQL_ES_MOTO = "(v.tipo_envio ILIKE '%moto%' OR v.tipo_envio ILIKE '%envío lima%' OR v.tipo_envio ILIKE '%envio lima%')"


def asegurar_tabla(conn=None):
    sql = """CREATE TABLE IF NOT EXISTS envios_moto (
        id_venta INTEGER PRIMARY KEY, courier TEXT NOT NULL DEFAULT 'ESERVICE', estado TEXT NOT NULL DEFAULT 'por_programar',
        fecha_programada DATE, envio_paga TEXT, costo_servicio NUMERIC, costo_real NUMERIC, notas TEXT,
        entregado_en TIMESTAMP, creado TIMESTAMP DEFAULT NOW(), actualizado TIMESTAMP DEFAULT NOW())"""
    extra = "ALTER TABLE envios_moto ADD COLUMN IF NOT EXISTS cobrado_cliente NUMERIC"
    if conn is not None:
        conn.execute(text(sql))
        conn.execute(text(extra))
    else:
        with engine.begin() as c:
            c.execute(text(sql))
            c.execute(text(extra))


def valores_por_defecto(courier, tarifa=None, envio_paga=None, costo_estimado=None):
    """(envio_paga, costo_servicio) según el courier."""
    if courier == 'ESERVICE':
        return 'tienda', float(tarifa if tarifa not in (None, '') else TARIFA_ESERVICE)
    paga = envio_paga or 'cliente'
    return paga, (float(costo_estimado) if paga == 'incluido' and costo_estimado not in (None, '') else None)


def crear(conn, id_venta, courier='ESERVICE', tarifa=None, envio_paga=None, costo_estimado=None, notas=None, cobrado_cliente=None):
    """Se llama al registrar la venta (en la misma transacción). cobrado_cliente: lo que el cliente nos pagó por el envío
    (si no viene y el envío va «incluido», se toma ventas.costo_envio)."""
    asegurar_tabla(conn)
    paga, costo = valores_por_defecto(courier, tarifa, envio_paga, costo_estimado)
    conn.execute(text("""INSERT INTO envios_moto (id_venta, courier, envio_paga, costo_servicio, notas, cobrado_cliente)
        VALUES (:v, :c, :p, :s, :n, CASE WHEN :p = 'incluido'
                THEN COALESCE(CAST(:cc AS NUMERIC), (SELECT costo_envio FROM ventas WHERE id_venta = :v)) END)
        ON CONFLICT (id_venta) DO NOTHING"""),
        {'v': int(id_venta), 'c': courier, 'p': paga, 's': costo, 'n': notas, 'cc': cobrado_cliente})


def cambiar_courier(id_venta, courier, tarifa=None, envio_paga=None, costo_estimado=None, cobrado_cliente=None):
    paga, costo = valores_por_defecto(courier, tarifa, envio_paga, costo_estimado)
    with engine.begin() as c:
        asegurar_tabla(c)
        c.execute(text("""INSERT INTO envios_moto (id_venta, courier, envio_paga, costo_servicio, cobrado_cliente)
            VALUES (:v, :c, :p, :s, CASE WHEN :p = 'incluido'
                    THEN COALESCE(CAST(:cc AS NUMERIC), (SELECT costo_envio FROM ventas WHERE id_venta = :v)) END)
            ON CONFLICT (id_venta) DO UPDATE SET courier=:c, envio_paga=:p, costo_servicio=:s,
                cobrado_cliente=EXCLUDED.cobrado_cliente, actualizado=NOW()"""),
            {'v': int(id_venta), 'c': courier, 'p': paga, 's': costo, 'cc': cobrado_cliente})


def marcar(id_venta, estado, fecha_programada=None, costo_real=None, notas=None):
    with engine.begin() as c:
        asegurar_tabla(c)
        c.execute(text("""UPDATE envios_moto SET estado=:e,
                fecha_programada = COALESCE(:f, fecha_programada),
                costo_real = COALESCE(:cr, costo_real),
                notas = COALESCE(:n, notas),
                entregado_en = CASE WHEN :e = 'entregado' THEN COALESCE(entregado_en, NOW()) ELSE entregado_en END,
                actualizado = NOW()
            WHERE id_venta=:v"""), {'e': estado, 'f': fecha_programada, 'cr': costo_real, 'n': notas, 'v': int(id_venta)})


def programar(ids_venta, fecha):
    """«Generar lista para mañana» de E-service: los pedidos quedan programados para esa fecha."""
    with engine.begin() as c:
        asegurar_tabla(c)
        for v in ids_venta:
            c.execute(text("""UPDATE envios_moto SET estado='programado', fecha_programada=:f, actualizado=NOW()
                WHERE id_venta=:v AND estado NOT IN ('entregado','devuelto')"""), {'f': fecha, 'v': int(v)})


def de_ventas(conn, ids_venta):
    """{id_venta: fila de envios_moto} para mostrar en Seguimiento/Chat."""
    ids = [int(x) for x in ids_venta if x is not None]
    if not ids:
        return {}
    asegurar_tabla(conn)
    return {r.id_venta: r for r in conn.execute(text("SELECT * FROM envios_moto WHERE id_venta = ANY(:ids)"), {'ids': ids})}


def sincronizar():
    """Crea la ficha de envío de las ventas por motorizado que no la tienen (p. ej. pedidos de la web).
    Por defecto E-service, que es el courier principal; se puede cambiar en Seguimiento o en el Chat."""
    with engine.begin() as c:
        asegurar_tabla(c)
        n = c.execute(text(f"""INSERT INTO envios_moto (id_venta, courier, envio_paga, costo_servicio, notas)
            SELECT v.id_venta, 'ESERVICE', 'tienda', 10, 'creado automático (revisa el courier)'
            FROM ventas v WHERE {SQL_ES_MOTO} AND NOT COALESCE(v.anulado, FALSE)
              AND v.fecha_venta > NOW() - INTERVAL '30 days'
              AND NOT EXISTS (SELECT 1 FROM envios_moto e WHERE e.id_venta = v.id_venta)""")).rowcount
    return n


def cargar_historico():
    """Una sola vez: ventas por motorizado del año. Las que aparecen en el grupo de E-service → E-service con su
    estado y tarifa del cuadre; las demás → InDriver (estimado: el usuario usa casi siempre InDriver como alternativa)."""
    with engine.begin() as c:
        asegurar_tabla(c)
        n = c.execute(text(f"""
            INSERT INTO envios_moto (id_venta, courier, estado, fecha_programada, envio_paga, costo_servicio, costo_real,
                                     entregado_en, notas)
            SELECT v.id_venta,
                   CASE WHEN es.id_venta IS NOT NULL THEN 'ESERVICE' ELSE 'INDRIVER' END,
                   CASE WHEN es.id_venta IS NULL THEN 'entregado'
                        WHEN es.cuadre_estado ILIKE '%entreg%' OR es.verificacion = 'ok' THEN 'entregado'
                        WHEN es.verificacion = 'no_entregado' THEN 'no_entregado' ELSE 'entregado' END,
                   es.dia,
                   CASE WHEN es.id_venta IS NOT NULL THEN 'tienda' ELSE 'cliente' END,
                   CASE WHEN es.id_venta IS NOT NULL THEN COALESCE(es.cuadre_precio, 10) END,
                   es.cuadre_precio,
                   COALESCE(es.fecha, v.fecha_venta),
                   CASE WHEN es.id_venta IS NULL THEN 'histórico: sin ficha en el grupo E-service, se asume InDriver'
                        ELSE 'histórico: ficha en el grupo E-service' END
            FROM ventas v
            LEFT JOIN LATERAL (SELECT * FROM eservice_entregas x WHERE x.id_venta = v.id_venta ORDER BY x.dia DESC LIMIT 1) es ON TRUE
            WHERE {SQL_ES_MOTO} AND NOT COALESCE(v.anulado, FALSE) AND v.fecha_venta >= '2026-01-01'
              AND v.fecha_venta < NOW() - INTERVAL '3 days'
            ON CONFLICT (id_venta) DO NOTHING""")).rowcount
    return n


def resumen_texto(e):
    """Una línea para Chat/Seguimiento: «🛵 E-service · 📅 Programado 17-dic · S/10»."""
    if e is None:
        return ''
    partes = [COURIERS.get(e.courier, e.courier), ESTADOS.get(e.estado, e.estado)]
    if e.fecha_programada and e.estado in ('programado', 'en_ruta', 'no_entregado', 'reprogramado'):
        partes[-1] += f" {e.fecha_programada:%d-%m}"
    if e.courier == 'ESERVICE' and e.costo_servicio:
        partes.append(f"servicio S/{float(e.costo_servicio):g}")
    elif e.envio_paga == 'cliente':
        partes.append('envío lo paga el cliente')
    elif e.envio_paga == 'incluido':
        cobrado = getattr(e, 'cobrado_cliente', None)
        pagado = getattr(e, 'costo_real', None) or e.costo_servicio
        txt = "envío incluido"
        if cobrado is not None and cobrado == cobrado:
            txt += f": cobrado S/{float(cobrado):g}"
        if pagado is not None and pagado == pagado:
            txt += f" · pagamos {'' if getattr(e, 'costo_real', None) else '~'}S/{float(pagado):g}"
            if cobrado is not None and cobrado == cobrado:
                dif = float(cobrado) - float(pagado)
                if abs(dif) >= 0.01:
                    txt += f" ({'+' if dif > 0 else '−'}S/{abs(dif):g})"
        partes.append(txt)
    return ' · '.join(partes)


if __name__ == '__main__':
    import sys
    if '--historico' in sys.argv:
        print('histórico cargado:', cargar_historico())
    print('nuevos sin ficha:', sincronizar())
