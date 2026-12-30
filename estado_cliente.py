"""
estado_cliente.py — Etapa del cliente: historial de cambios y cambio seguro desde el Chat (pedido del usuario, 30-dic-2026: Mei
pasó sola o por error a «Sin empezar» con un pedido sin entregar, y su saldo de S/90 se borró).

- Historial: un trigger de la base anota en clientes_estado_log TODO cambio de clientes.estado, venga de donde venga. El origen es
  el que declare la transacción (origen(c, "Chat")) o, si no, el programa que hizo el cambio (application_name, ver database.py).
- cambiar(): solo escribe si el estado sigue siendo el que la persona veía, y solo pone en 0 los saldos que se marquen.
"""
from sqlalchemy import text

from database import engine

SALDO = ("COALESCE(CASE WHEN TRIM(v.pendiente_pago::text) ~ '^-?[0-9]+([.][0-9]+)?$' "
         "THEN TRIM(v.pendiente_pago::text)::numeric END, 0)")
_listo = False


def asegurar():
    global _listo
    if _listo:
        return
    with engine.begin() as c:
        if not c.execute(text("SELECT 1 FROM pg_trigger WHERE tgname = 'clientes_estado_log_tg' AND NOT tgisinternal")).first():
            c.execute(text("SET LOCAL lock_timeout = '3s'"))
            c.execute(text("""CREATE TABLE IF NOT EXISTS clientes_estado_log (
                id BIGSERIAL PRIMARY KEY, id_cliente INTEGER NOT NULL, fecha TIMESTAMP NOT NULL DEFAULT LOCALTIMESTAMP,
                antes TEXT, despues TEXT, origen TEXT)"""))
            c.execute(text("CREATE INDEX IF NOT EXISTS idx_clientes_estado_log ON clientes_estado_log (id_cliente, id DESC)"))
            # si el historial falla, el cambio de estado se hace igual
            c.execute(text("""CREATE OR REPLACE FUNCTION clientes_estado_log_fn() RETURNS trigger LANGUAGE plpgsql AS $f$
                BEGIN
                    BEGIN
                        INSERT INTO clientes_estado_log (id_cliente, antes, despues, origen)
                        VALUES (NEW.id_cliente, OLD.estado, NEW.estado, LEFT(COALESCE(NULLIF(current_setting('km.origen', TRUE), ''),
                                NULLIF(current_setting('application_name', TRUE), ''), 'desconocido'), 200));
                    EXCEPTION WHEN OTHERS THEN NULL;
                    END;
                    RETURN NULL;
                END $f$"""))
            c.execute(text("""CREATE TRIGGER clientes_estado_log_tg AFTER UPDATE OF estado ON clientes FOR EACH ROW
                WHEN (OLD.estado IS DISTINCT FROM NEW.estado) EXECUTE FUNCTION clientes_estado_log_fn()"""))
    _listo = True


def origen(c, donde):
    """Declara desde dónde se hace el cambio (solo vale para esta transacción). En el panel se añade el equipo."""
    try:
        import streamlit as st
        ag = st.context.headers.get("User-Agent") or ""
        eq = next((n for k, n in (("Android", "Android"), ("iPhone", "iPhone"), ("iPad", "iPad"), ("Windows", "Windows"), ("Mac OS", "Mac"),
                                  ("Linux", "Linux")) if k in ag), "")
        extra = " · ".join(x for x in (eq, st.context.ip_address or "") if x)
        donde += f" ({extra})" if extra else ""
    except Exception:
        pass
    c.execute(text("SELECT set_config('km.origen', :o, TRUE)"), {"o": donde[:200]})


def historial(id_cliente, n=8):
    with engine.connect() as c:
        return c.execute(text("SELECT fecha, antes, despues, origen FROM clientes_estado_log WHERE id_cliente = :i ORDER BY id DESC LIMIT :n"),
                         {"i": int(id_cliente), "n": n}).fetchall()


def ventas_con_saldo(id_cliente):
    """Ventas vigentes con algo por cobrar: [{id_venta, saldo, entregada}]."""
    with engine.connect() as c:
        return [dict(r) for r in c.execute(text(f"""SELECT v.id_venta, {SALDO} AS saldo,
                (EXISTS (SELECT 1 FROM envios_moto e WHERE e.id_venta = v.id_venta AND e.estado = 'entregado')
                 OR EXISTS (SELECT 1 FROM shalom_rastreo s WHERE s.id_venta = v.id_venta AND s.estado ILIKE 'entregad%')) AS entregada
            FROM ventas v WHERE v.id_cliente = :i AND NOT COALESCE(v.anulado, FALSE) AND {SALDO} > 0 ORDER BY v.id_venta"""),
            {"i": int(id_cliente)}).mappings()]


def cambiar(id_cliente, de, a, id_etapa, donde, saldar=()):
    """Cambia la etapa si el cliente sigue en «de». saldar: ventas cuyo saldo se pone en 0. Devuelve False si ya había cambiado."""
    asegurar()
    with engine.begin() as c:
        origen(c, donde)
        n = c.execute(text("""UPDATE clientes SET estado = :a, id_etapa = :e WHERE id_cliente = :i
                              AND LOWER(COALESCE(NULLIF(TRIM(estado), ''), 'Sin empezar')) = LOWER(TRIM(:de))"""),
                      {"a": a, "e": None if id_etapa is None else int(id_etapa), "i": int(id_cliente), "de": de}).rowcount
        if n and saldar:
            c.execute(text("UPDATE ventas SET pendiente_pago = '0' WHERE id_cliente = :i AND id_venta = ANY(:v)"),
                      {"i": int(id_cliente), "v": [int(x) for x in saldar]})
    return bool(n)
