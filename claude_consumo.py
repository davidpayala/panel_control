#!/home/panel-control/panel-control/.venv/bin/python
"""
claude_consumo.py — Cuánto se consume de Claude y en qué (pedido del usuario, 19-dic-2026).

Fuente: los registros que Claude Code guarda de cada sesión en ~/.claude/projects/*/*.jsonl (cada respuesta
trae su modelo y sus tokens). Se importan de forma incremental a la tabla claude_consumo (una fila por
respuesta) y cada sesión se clasifica por proceso:
  · conversaciones con Claude Code (las que tiene David, como esta),
  · procesos automáticos (claude -p): guías Shalom, E-service, agentes de los grupos, Yape, SEO, perfiles…
El costo es el EQUIVALENTE a precio de API (US$ por millón de tokens); si la cuenta usa un plan de Claude,
sirve para comparar en qué se consume, no es lo que se cobra.

Uso (también es la herramienta del agente del grupo «Claude»):
    ./claude_consumo.py resumen [--dias N]          # total, por proceso y por modelo, contra el periodo anterior
    ./claude_consumo.py por-dia [--dias N]          # total de cada día
    ./claude_consumo.py proceso "NOMBRE" [--dias N] # detalle de un proceso: llamadas, modelo, costo medio, días
    ./claude_consumo.py sesiones [--dias N] [--n N] # conversaciones más caras con su tema (primer mensaje)
    ./claude_consumo.py semanal                     # publica el resumen de la semana en el grupo «Claude» (cron)
    ./claude_consumo.py importar                    # solo importa lo nuevo
"""
import argparse
import datetime as dt
import glob
import json
import os
import re
import sys

RAIZ = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, RAIZ)
from sqlalchemy import text

from database import engine

CARPETA = os.path.expanduser("~/.claude/projects")
GRUPO = "120363435188404161@g.us"      # «Claude»
LINEA = "principal"

# US$ por millón de tokens: (entrada, salida, lectura de caché). Escritura de caché: 5 min = 1,25×, 1 h = 2× la entrada.
PRECIOS = [
    ("opus-5-5", (4.0, 20.0, 0.20)), ("opus", (5.0, 25.0, 0.50)),
    ("sonnet", (2.0, 10.0, 0.10)),
    ("haiku-5-5", (0.10, 0.50, 0.01)), ("haiku", (1.0, 5.0, 0.10)),
    ("fable", (8.0, 40.0, 0.20)),
]

# (expresión sobre el primer mensaje o la carpeta, nombre del proceso)
REGLAS = [
    (r"dentro del grupo de WhatsApp «([^»]+)»", None),          # agentes de grupos (nombre del grupo)
    (r"Llegó este Yape", "Revisión Yape (investigar pagos)"),
    (r"análisis semanal de SEO", "Resumen SEO semanal"),
    (r"gu[ií]a/ticket de la agencia Shalom", "Guías Shalom (leer fotos)"),
    (r"motorizado|cuadre|comprobante de pago|-tmp-eserv", "E-service (leer fotos y cuadres)"),
    (r"lente de contacto de color \(producto|-tmp-mlfotos", "Mercado Libre (revisar fotos)"),
    (r"foto ORIGINAL|foto original|-tmp-buscar-raw|fotos de producto del lente", "Búsqueda de fotos RAW"),
    (r"analista de clientes", "Perfiles de clientes (semanal)"),
    (r"revisor quincenal de WAHA", "Revisión WAHA (quincenal)"),
    (r"factura", "Facturas de compra (leer)"),
    (r"^\s*responde solo: ok", "Pruebas"),
]


def precio(modelo):
    m = (modelo or "").lower()
    for clave, p in PRECIOS:
        if clave in m:
            return p
    return PRECIOS[0][1]


def costo(modelo, u):
    pe, ps, pl = precio(modelo)
    cc = u.get("cache_creation") or {}
    c1h = cc.get("ephemeral_1h_input_tokens")
    c5m = cc.get("ephemeral_5m_input_tokens")
    escritura = u.get("cache_creation_input_tokens") or 0
    if c1h is None and c5m is None:
        c5m, c1h = escritura, 0
    return ((u.get("input_tokens") or 0) * pe + (u.get("output_tokens") or 0) * ps
            + (u.get("cache_read_input_tokens") or 0) * pl + (c5m or 0) * pe * 1.25 + (c1h or 0) * pe * 2) / 1e6


def asegurar():
    with engine.begin() as c:
        c.execute(text("""CREATE TABLE IF NOT EXISTS claude_consumo (
            id_msg TEXT PRIMARY KEY, fecha TIMESTAMP, sesion TEXT, tipo TEXT, proceso TEXT, modelo TEXT,
            entrada BIGINT, salida BIGINT, cache_escritura BIGINT, cache_lectura BIGINT, costo_usd NUMERIC)"""))
        c.execute(text("CREATE INDEX IF NOT EXISTS idx_claude_consumo_fecha ON claude_consumo (fecha)"))
        c.execute(text("""CREATE TABLE IF NOT EXISTS claude_consumo_archivos (
            ruta TEXT PRIMARY KEY, leido BIGINT DEFAULT 0, tipo TEXT, proceso TEXT, tema TEXT)"""))


def clasificar(carpeta, entrypoint, primero):
    if entrypoint and entrypoint != "sdk-cli":
        return "conversacion", "Conversaciones con Claude Code"
    base = f"{primero or ''} {carpeta}"
    for patron, nombre in REGLAS:
        m = re.search(patron, base, re.I)
        if m:
            return "automatico", nombre or f"Grupo «{m.group(1)}» (respuestas)"
    if carpeta == "-home-panel-control-panel-control" and len(primero or "") > 20:
        return "conversacion", "Conversaciones con Claude Code"     # sesiones abiertas por SDK con un pedido de David
    return "automatico", "Otros automáticos: " + re.sub(r"\s+", " ", (primero or carpeta))[:45]


def _primer_texto(m):
    cont = m.get("content")
    if isinstance(cont, str):
        return cont
    if isinstance(cont, list):
        for b in cont:
            if isinstance(b, dict) and b.get("type") == "text":
                return b.get("text")
    return None


def importar():
    asegurar()
    with engine.connect() as c:
        hechos = {r.ruta: r for r in c.execute(text("SELECT * FROM claude_consumo_archivos"))}
    nuevos = 0
    for ruta in glob.glob(os.path.join(CARPETA, "*", "*.jsonl")):
        tam = os.path.getsize(ruta)
        prev = hechos.get(ruta)
        if prev and prev.leido >= tam:
            continue
        if prev and not prev.proceso:
            prev = None
        carpeta = os.path.basename(os.path.dirname(ruta))
        sesion = os.path.basename(ruta)[:-6]
        tipo, proceso, tema = (prev.tipo, prev.proceso, prev.tema) if prev and prev.proceso else (None, None, None)
        filas = {}
        leido = prev.leido if prev and prev.proceso else 0
        with open(ruta, "rb") as fh:
            fh.seek(leido)
            entry, primero = None, None
            for linea in fh:
                if not linea.endswith(b"\n"):      # línea a medio escribir: se lee en la próxima pasada
                    break
                leido += len(linea)
                try:
                    j = json.loads(linea)
                except ValueError:
                    continue
                if not proceso:
                    entry = entry or j.get("entrypoint")
                    m = j.get("message")
                    if primero is None and j.get("type") == "user" and isinstance(m, dict):
                        primero = _primer_texto(m) or ""
                    if primero is not None and entry:
                        tipo, proceso = clasificar(carpeta, entry, primero)
                        tema = re.sub(r"\s+", " ", primero)[:200]
                m = j.get("message")
                if isinstance(m, dict) and m.get("usage") and m.get("id") and m.get("model") != "<synthetic>":
                    u = m["usage"]
                    filas[m["id"]] = {"id": m["id"], "f": j.get("timestamp"), "mod": m.get("model"),
                                      "e": u.get("input_tokens") or 0, "s": u.get("output_tokens") or 0,
                                      "ce": u.get("cache_creation_input_tokens") or 0, "cl": u.get("cache_read_input_tokens") or 0,
                                      "c": costo(m.get("model"), u)}
            if not proceso:
                tipo, proceso = clasificar(carpeta, entry, primero)
                tema = re.sub(r"\s+", " ", primero or "")[:200]
        with engine.begin() as c:
            for f in filas.values():
                fecha = None
                if f["f"]:   # UTC → hora de Lima
                    fecha = dt.datetime.fromisoformat(f["f"].replace("Z", "+00:00")).astimezone(
                        dt.timezone(dt.timedelta(hours=-5))).replace(tzinfo=None)
                c.execute(text("""INSERT INTO claude_consumo (id_msg, fecha, sesion, tipo, proceso, modelo, entrada, salida,
                                  cache_escritura, cache_lectura, costo_usd)
                                  VALUES (:id, :fe, :se, :t, :p, :mod, :e, :s, :ce, :cl, :c)
                                  ON CONFLICT (id_msg) DO UPDATE SET salida = GREATEST(claude_consumo.salida, EXCLUDED.salida),
                                  costo_usd = GREATEST(claude_consumo.costo_usd, EXCLUDED.costo_usd)"""),
                          {**f, "fe": fecha, "se": sesion, "t": tipo, "p": proceso})
            c.execute(text("""INSERT INTO claude_consumo_archivos (ruta, leido, tipo, proceso, tema) VALUES (:r, :l, :t, :p, :te)
                              ON CONFLICT (ruta) DO UPDATE SET leido = EXCLUDED.leido, tipo = EXCLUDED.tipo,
                              proceso = EXCLUDED.proceso, tema = EXCLUDED.tema"""),
                      {"r": ruta, "l": leido, "t": tipo, "p": proceso, "te": tema})
        nuevos += len(filas)
    # Antes del 19-dic-2026 20:45 los agentes de los grupos no guardaban sesión: su costo está en agente_grupos_log
    with engine.begin() as c:
        if c.execute(text("SELECT to_regclass('agente_grupos_log')")).scalar():
            c.execute(text("""INSERT INTO claude_consumo (id_msg, fecha, sesion, tipo, proceso, modelo, entrada, salida,
                                  cache_escritura, cache_lectura, costo_usd)
                              SELECT 'agl-' || l.id, l.creado, 'agl-' || l.id, 'automatico',
                                     'Grupo «' || COALESCE(a.nombre, '?') || '» (respuestas)', 'claude-sonnet-5-5', 0, 0, 0, 0, l.costo_usd
                              FROM agente_grupos_log l LEFT JOIN agente_grupos a ON a.grupo_id = l.grupo_id
                              WHERE l.costo_usd IS NOT NULL AND l.creado < TIMESTAMP '2026-12-19 20:45'
                              ON CONFLICT (id_msg) DO NOTHING"""))
    return nuevos


# ------------------------------------------------------------------ consultas
def _usd(x):
    return f"US$ {float(x or 0):,.2f}"


def _rango(dias, atras=0):
    hasta = dt.datetime.now() - dt.timedelta(days=dias * atras)
    return hasta - dt.timedelta(days=dias), hasta


def totales(dias):
    with engine.connect() as c:
        d, h = _rango(dias)
        d0, h0 = _rango(dias, 1)
        q = "SELECT COALESCE(SUM(costo_usd), 0), COUNT(*), COUNT(DISTINCT sesion) FROM claude_consumo WHERE fecha >= :d AND fecha < :h"
        act = c.execute(text(q), {"d": d, "h": h}).fetchone()
        ant = c.execute(text(q), {"d": d0, "h": h0}).fetchone()
        proc = c.execute(text("""SELECT proceso, tipo, SUM(costo_usd) AS c, COUNT(*) AS n, COUNT(DISTINCT sesion) AS ses
                                 FROM claude_consumo WHERE fecha >= :d AND fecha < :h GROUP BY proceso, tipo ORDER BY c DESC"""),
                         {"d": d, "h": h}).fetchall()
        proc_ant = dict(c.execute(text("SELECT proceso, SUM(costo_usd) FROM claude_consumo WHERE fecha >= :d AND fecha < :h GROUP BY proceso"),
                                  {"d": d0, "h": h0}).fetchall())
        mods = c.execute(text("""SELECT modelo, SUM(costo_usd) AS c, SUM(entrada + cache_escritura + cache_lectura) AS ent, SUM(salida) AS sal
                                 FROM claude_consumo WHERE fecha >= :d AND fecha < :h GROUP BY modelo ORDER BY c DESC"""),
                         {"d": d, "h": h}).fetchall()
    return act, ant, proc, proc_ant, mods


def resumen(a):
    importar()
    act, ant, proc, proc_ant, mods = totales(a.dias)
    cambio = f" ({(float(act[0]) / float(ant[0]) - 1) * 100:+.0f} % vs los {a.dias} días anteriores: {_usd(ant[0])})" if ant[0] else ""
    print(f"ÚLTIMOS {a.dias} DÍAS: {_usd(act[0])} equivalente API{cambio} · {act[2]} sesiones · {act[1]} respuestas")
    print("POR PROCESO:")
    for p in proc:
        pa = proc_ant.get(p.proceso)
        print(f"  {p.proceso} [{p.tipo}]: {_usd(p.c)} ({float(p.c) / float(act[0]) * 100:.0f} %) · {p.ses} sesiones/llamadas"
              + (f" · antes {_usd(pa)}" if pa else " · nuevo"))
    print("POR MODELO:")
    for m in mods:
        print(f"  {m.modelo}: {_usd(m.c)} · {int(m.ent or 0) / 1e6:.1f} M tokens de entrada (incl. caché) · {int(m.sal or 0) / 1e6:.2f} M de salida")


def por_dia(a):
    importar()
    with engine.connect() as c:
        for r in c.execute(text("""SELECT fecha::date AS d, SUM(costo_usd) AS c,
                                          SUM(CASE WHEN tipo = 'conversacion' THEN costo_usd ELSE 0 END) AS conv
                                   FROM claude_consumo WHERE fecha >= NOW() - make_interval(days => :n) GROUP BY 1 ORDER BY 1"""),
                            {"n": a.dias}):
            print(f"  {r.d:%a %d-%m}: {_usd(r.c)} (conversaciones {_usd(r.conv)}, automáticos {_usd(float(r.c) - float(r.conv))})")


def proceso(a):
    importar()
    with engine.connect() as c:
        filas = c.execute(text("""SELECT proceso, modelo, COUNT(DISTINCT sesion) AS ses, COUNT(*) AS n, SUM(costo_usd) AS c,
                                         SUM(entrada + cache_escritura + cache_lectura) AS ent, SUM(salida) AS sal
                                  FROM claude_consumo WHERE proceso ILIKE :p AND fecha >= NOW() - make_interval(days => :n)
                                  GROUP BY proceso, modelo ORDER BY c DESC"""), {"p": f"%{a.nombre}%", "n": a.dias}).fetchall()
        dias = c.execute(text("""SELECT fecha::date AS d, SUM(costo_usd) AS c, COUNT(DISTINCT sesion) AS ses FROM claude_consumo
                                 WHERE proceso ILIKE :p AND fecha >= NOW() - make_interval(days => :n) GROUP BY 1 ORDER BY 1"""),
                         {"p": f"%{a.nombre}%", "n": a.dias}).fetchall()
    if not filas:
        sys.exit("No hay consumo con ese nombre de proceso (usa «resumen» para ver los nombres).")
    for f in filas:
        print(f"  {f.proceso} · {f.modelo}: {_usd(f.c)} · {f.ses} sesiones/llamadas ({_usd(float(f.c) / max(f.ses, 1))} c/u) · "
              f"{f.n} respuestas · {int(f.ent or 0) / 1e6:.2f} M tokens entrada · {int(f.sal or 0) / 1e3:.0f} mil salida")
    print("POR DÍA: " + " · ".join(f"{d.d:%d-%m} {_usd(d.c)} ({d.ses})" for d in dias))


def sesiones(a):
    importar()
    with engine.connect() as c:
        for s in c.execute(text("""SELECT k.sesion, MIN(k.fecha) AS ini, MAX(k.fecha) AS fin, SUM(k.costo_usd) AS c, COUNT(*) AS n,
                                          MAX(ar.tema) AS tema
                                   FROM claude_consumo k LEFT JOIN claude_consumo_archivos ar ON ar.ruta LIKE '%' || k.sesion || '.jsonl'
                                   WHERE k.tipo = 'conversacion' AND k.fecha >= NOW() - make_interval(days => :d)
                                   GROUP BY k.sesion ORDER BY c DESC LIMIT :n"""), {"d": a.dias, "n": a.n}):
            print(f"  {_usd(s.c)} · {s.ini:%d-%m %H:%M}→{s.fin:%d-%m %H:%M} · {s.n} respuestas · tema: {(s.tema or '—')[:140]}")


def semanal(_a):
    importar()
    act, ant, proc, proc_ant, mods = totales(7)
    total = float(act[0])
    conv = sum(float(p.c) for p in proc if p.tipo == "conversacion")
    lineas = [f"🤖 *Consumo de Claude · últimos 7 días*",
              f"Total: *{_usd(total)}*" + (f" ({(total / float(ant[0]) - 1) * 100:+.0f} % vs la semana anterior, {_usd(ant[0])})" if ant[0] else ""),
              f"• Conversaciones con Claude Code: {_usd(conv)} ({conv / total * 100:.0f} %)" if total else "",
              f"• Procesos automáticos: {_usd(total - conv)} ({(total - conv) / total * 100:.0f} %)" if total else "",
              "", "*Dónde más se consume:*"]
    for p in proc[:7]:
        pa = proc_ant.get(p.proceso)
        tend = "" if not pa else (" ↑" if float(p.c) > float(pa) * 1.2 else " ↓" if float(p.c) < float(pa) * 0.8 else "")
        lineas.append(f"• {p.proceso}: {_usd(p.c)} ({float(p.c) / total * 100:.0f} %){tend}")
    lineas += ["", "*Por modelo:* " + " · ".join(f"{m.modelo.replace('claude-', '')} {_usd(m.c)}" for m in mods),
               "", "_Es el equivalente a precio de API (sirve para comparar). Pregúntame aquí: «¿en qué más se consume?», "
                   "«¿cuánto gastó E-service?», «¿qué conversación costó más?»._"]
    msg = "\n".join(l for l in lineas if l is not None)
    print(msg)
    import grupos_wsp
    grupos_wsp.enviar_a_grupo(GRUPO, msg, LINEA)


def main():
    ap = argparse.ArgumentParser(description="Consumo de Claude")
    sp = ap.add_subparsers(dest="cmd", required=True)
    p = sp.add_parser("resumen"); p.add_argument("--dias", type=int, default=7); p.set_defaults(f=resumen)
    p = sp.add_parser("por-dia"); p.add_argument("--dias", type=int, default=14); p.set_defaults(f=por_dia)
    p = sp.add_parser("proceso"); p.add_argument("nombre"); p.add_argument("--dias", type=int, default=30); p.set_defaults(f=proceso)
    p = sp.add_parser("sesiones"); p.add_argument("--dias", type=int, default=7); p.add_argument("--n", type=int, default=10)
    p.set_defaults(f=sesiones)
    sp.add_parser("semanal").set_defaults(f=semanal)
    sp.add_parser("importar").set_defaults(f=lambda a: print("nuevas respuestas:", importar()))
    a = ap.parse_args()
    a.f(a)


if __name__ == "__main__":
    main()
