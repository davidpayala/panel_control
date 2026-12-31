#!/home/panel-control/panel-control/.venv/bin/python
"""
seo_cli.py — Acciones de SEO para el agente del grupo «SEO» (agente_grupos.py).

Es lo ÚNICO que Claude puede ejecutar desde el grupo. Los cambios en la web (páginas, artículos nuevos,
snippets) NO se hacen desde aquí: se anotan como pedido («pedir») y los hace la revisión semanal de los
sábados, que avisa en el grupo cuando termina.

    ./seo_cli.py estado                       # último reporte, pendientes, pedidos, blog y búsquedas por confirmar
    ./seo_cli.py reporte [ID]                 # análisis completo de un reporte (por defecto el último)
    ./seo_cli.py pendientes                   # pendientes del usuario y pedidos para Claude
    ./seo_cli.py hecho ID [--nota TEXTO]      # el usuario hizo el pendiente #ID
    ./seo_cli.py descartar ID [--nota TEXTO]  # el usuario no lo hará / ya no aplica
    ./seo_cli.py avisos [--comprobar]         # avisos abiertos del reporte (A12…); --comprobar los verifica en Google y la web
    ./seo_cli.py aviso-listo A12 [--nota TEXTO]   # cierra un aviso del reporte ya resuelto
    ./seo_cli.py nuevo "TEXTO" [--prioridad alta|media|baja] [--como TEXTO]   # pendiente nuevo del usuario
    ./seo_cli.py pedir "TEXTO" [--prioridad ...]   # pedido para Claude (lo hace la revisión semanal)
    ./seo_cli.py busquedas                    # temas de búsqueda → página (y los que esperan respuesta)
    ./seo_cli.py fijar-busqueda "TEMA" URL [--nota TEXTO]  # el usuario confirma la página de un tema
    ./seo_cli.py fijar-busqueda "TEMA NUEVO" URL --patron REGEX --termino "búsqueda principal"   # tema nuevo
    ./seo_cli.py blog                         # artículos programados, borradores y publicados recientes
    ./seo_cli.py publicar ID                  # publica un artículo ya escrito (y avisa en el grupo)
    ./seo_cli.py programar ID AAAA-MM-DD      # programa un artículo ya escrito
"""
import argparse
import json
import os
import sys
from datetime import datetime

os.chdir(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.getcwd())
sys.path.insert(0, os.path.join(os.getcwd(), "recurrente"))

from sqlalchemy import text

from database import engine
import seo_grupo


def _ultimo(c, id_rep=None):
    return c.execute(text("SELECT * FROM seo_reportes " + ("WHERE id = :i" if id_rep else "ORDER BY id DESC LIMIT 1")),
                     {"i": id_rep}).mappings().fetchone()


def estado(_a):
    seo_grupo.asegurar_tablas()
    with engine.connect() as c:
        r = _ultimo(c)
        con_analisis = c.execute(text("SELECT id, fecha, analisis FROM seo_reportes WHERE analisis IS NOT NULL "
                                      "ORDER BY id DESC LIMIT 1")).mappings().fetchone()
    if r:
        print(f"ÚLTIMO REPORTE #{r['id']} del {r['fecha']:%d/%m/%Y %H:%M}")
        k = r["kpis"] or {}
        ant = k.get("_semana_anterior") or {}
        for clave in ("organico_clics_7d", "organico_impresiones_7d", "organico_posicion", "shopping_impresiones_7d",
                      "shopping_clics_7d", "lcp_movil_ms", "resenas_aprobadas", "articulos_publicados", "google_rechazados"):
            if clave in k:
                print(f"  {clave}: {k[clave]} (antes {ant.get(clave, '?')})")
        acc = r["acciones"] or {}
        print("  Acciones de Claude del reporte:", *[f"\n   - {x}" for x in acc.get("claude", [])])
        print("  Acciones del usuario del reporte:", *[f"\n   - {x}" for x in acc.get("usuario", [])])
    if con_analisis:
        print(f"\nRESUMEN DEL ÚLTIMO ANÁLISIS (#{con_analisis['id']}, {con_analisis['fecha']:%d/%m}):")
        print("\n".join(con_analisis["analisis"].splitlines()[:6]))
    print()
    pendientes(None)
    print()
    blog(None)
    print()
    import busquedas_seo
    preg = [m for m in busquedas_seo.mapa() if m["estado"] != "confirmado"]
    print(f"BÚSQUEDAS SIN CONFIRMAR ({len(preg)}):")
    for m in preg:
        print(f"  «{m['tema']}» → {m['url'] or '?'} · {m['estado']} · {m['nota'] or ''}")
    print("\nPróxima revisión semanal: sábado 7:42 (Lima).")


def reporte(a):
    with engine.connect() as c:
        r = c.execute(text("SELECT id, fecha, analisis, acciones FROM seo_reportes WHERE analisis IS NOT NULL "
                           + ("AND id = :i" if a.id else "ORDER BY id DESC LIMIT 1")), {"i": a.id}).mappings().fetchone()
    if not r:
        sys.exit("No hay reporte con análisis.")
    print(f"REPORTE #{r['id']} del {r['fecha']:%d/%m/%Y}\n\n{r['analisis']}")


def pendientes(_a):
    seo_grupo.asegurar_tablas()
    us, cl = seo_grupo.abiertos("usuario"), seo_grupo.abiertos("claude")
    print(f"PENDIENTES DEL USUARIO ({len(us)}):")
    for p in us:
        print(f"  #{p['id']} [{p['prioridad']}] {p['texto']}" + (f" — cómo: {p['como']}" if p["como"] else "")
              + f" (desde {p['creado']:%d/%m}, {p['origen'] or ''})")
    print(f"PEDIDOS PARA CLAUDE, los hace la revisión semanal ({len(cl)}):")
    for p in cl:
        print(f"  #{p['id']} [{p['prioridad']}] {p['texto']} (pedido el {p['creado']:%d/%m})")
    with engine.connect() as c:
        cerr = c.execute(text("SELECT id, texto, estado, nota, cerrado FROM seo_pendientes WHERE estado <> 'pendiente' "
                              "AND cerrado > NOW() - INTERVAL '14 days' ORDER BY cerrado DESC")).mappings().fetchall()
    if cerr:
        print("CERRADOS (14 días):")
        for p in cerr:
            print(f"  #{p['id']} {p['estado']} {p['cerrado']:%d/%m} · {p['texto']}" + (f" · {p['nota']}" if p["nota"] else ""))


def _cerrar(a, estado_):
    seo_grupo.asegurar_tablas()
    t = seo_grupo.cerrar_pendiente(a.id, estado_, a.nota)
    print(f"#{a.id} marcado como {estado_}: {t}" if t else f"No hay un pendiente abierto #{a.id}.")


def avisos(a):
    import seo_avisos
    if a.comprobar:
        seo_avisos.revisar()
    for x in seo_avisos.listar(estado="abierto"):
        print(f"  A{x['id']} [{x['para']}] {x['texto']}")


def aviso_listo(a):
    import seo_avisos
    n = int(a.id.upper().lstrip("A#"))
    t = seo_avisos.cerrar(n, a.nota or "")
    print(f"A{n} cerrado: {t}" if t else f"No hay un aviso abierto A{n}.")


def hecho(a):
    _cerrar(a, "hecho")


def descartar(a):
    _cerrar(a, "descartado")


def _nuevo(a, para):
    seo_grupo.asegurar_tablas()
    with engine.begin() as c:
        i = c.execute(text("""INSERT INTO seo_pendientes (texto, como, prioridad, origen, para)
                              VALUES (:t, :c, :p, 'grupo', :para) RETURNING id"""),
                      {"t": a.texto, "c": getattr(a, "como", None), "p": a.prioridad, "para": para}).scalar()
    print(f"Anotado #{i} ({'pendiente del usuario' if para == 'usuario' else 'pedido para la revisión semanal del sábado'}).")


def nuevo(a):
    _nuevo(a, "usuario")


def pedir(a):
    _nuevo(a, "claude")


def busquedas(_a):
    import busquedas_seo
    for m in busquedas_seo.mapa():
        print(f"  «{m['tema']}» → {m['url'] or '?'} · {m['estado']}" + (f" · {m['nota']}" if m["nota"] else ""))


def fijar_busqueda(a):
    import busquedas_seo
    temas = {m["tema"] for m in busquedas_seo.mapa()}
    if a.tema not in temas:
        if not (a.patron and a.termino):
            sys.exit(f"No existe el tema «{a.tema}». Temas: {sorted(temas)}. Para uno nuevo da --patron y --termino.")
        import re
        re.compile(a.patron)
        with engine.begin() as c:   # antes de los temas genéricos (marcas, naturales, genérico, Perú)
            orden = 141 + c.execute(text("SELECT COUNT(*) FROM seo_busquedas_mapa WHERE orden BETWEEN 141 AND 149")).scalar()
            c.execute(text("""INSERT INTO seo_busquedas_mapa (orden, tema, patron, url, termino, estado, nota)
                              VALUES (:o, :t, :p, :u, :term, 'confirmado', :n)"""),
                      {"o": min(orden, 149), "t": a.tema, "p": a.patron, "u": a.url, "term": a.termino,
                       "n": a.nota or f"Tema nuevo confirmado por el usuario en el grupo SEO ({datetime.now():%d-%m-%Y})."})
        print(f"Tema nuevo «{a.tema}» → {a.url} creado y confirmado.")
        return
    busquedas_seo.fijar(a.tema, url=a.url, estado="confirmado",
                        nota=a.nota or f"Confirmado por el usuario en el grupo SEO ({datetime.now():%d-%m-%Y}).")
    print(f"Tema «{a.tema}» → {a.url} confirmado. La revisión semanal adaptará la página si hace falta.")


def blog(_a):
    import blog_publicacion as bp
    s = bp._wp()
    for estado_, titulo in (("future", "PROGRAMADOS"), ("draft", "BORRADORES"), ("publish", "PUBLICADOS RECIENTES")):
        r = s.get(f"{bp.API}/posts", params={"status": estado_, "per_page": 5, "context": "edit"}, timeout=60)
        posts = r.json() if r.ok and isinstance(r.json(), list) else []
        print(f"{titulo} ({len(posts)}):")
        for p in posts:
            print(f"  id {p['id']} · {p['date'][:10]} · {p['title']['raw'] if isinstance(p['title'], dict) else p['title']} · {p['link']}")


def publicar(a):
    import blog_publicacion as bp
    s = bp._wp()
    post = bp.publicar(s, a.id)
    if not post:
        sys.exit("Se publicó pero la página no responde 200: revisar.")
    if not bp.ya_avisado(a.id):
        bp.avisar(s, post)
    print(f"Publicado: {post['link']}")


def programar(a):
    import blog_publicacion as bp
    cuando = datetime.fromisoformat(a.fecha if "T" in a.fecha else a.fecha + "T10:00:00")
    if cuando <= datetime.now():
        sys.exit("La fecha debe ser futura.")
    bp.programar(bp._wp(), a.id, cuando)
    print(f"Artículo {a.id} programado para {cuando:%d/%m/%Y %H:%M}.")


def main():
    ap = argparse.ArgumentParser(description="Acciones SEO")
    sp = ap.add_subparsers(dest="cmd", required=True)
    sp.add_parser("estado").set_defaults(f=estado)
    p = sp.add_parser("reporte"); p.add_argument("id", type=int, nargs="?"); p.set_defaults(f=reporte)
    sp.add_parser("pendientes").set_defaults(f=pendientes)
    for n, fn in (("hecho", hecho), ("descartar", descartar)):
        p = sp.add_parser(n); p.add_argument("id", type=int); p.add_argument("--nota"); p.set_defaults(f=fn)
    p = sp.add_parser("avisos"); p.add_argument("--comprobar", action="store_true"); p.set_defaults(f=avisos)
    p = sp.add_parser("aviso-listo"); p.add_argument("id"); p.add_argument("--nota"); p.set_defaults(f=aviso_listo)
    p = sp.add_parser("nuevo"); p.add_argument("texto"); p.add_argument("--prioridad", default="media", choices=["alta", "media", "baja"])
    p.add_argument("--como"); p.set_defaults(f=nuevo)
    p = sp.add_parser("pedir"); p.add_argument("texto"); p.add_argument("--prioridad", default="media", choices=["alta", "media", "baja"])
    p.set_defaults(f=pedir)
    sp.add_parser("busquedas").set_defaults(f=busquedas)
    p = sp.add_parser("fijar-busqueda"); p.add_argument("tema"); p.add_argument("url"); p.add_argument("--nota")
    p.add_argument("--patron"); p.add_argument("--termino")
    p.set_defaults(f=fijar_busqueda)
    sp.add_parser("blog").set_defaults(f=blog)
    p = sp.add_parser("publicar"); p.add_argument("id", type=int); p.set_defaults(f=publicar)
    p = sp.add_parser("programar"); p.add_argument("id", type=int); p.add_argument("fecha"); p.set_defaults(f=programar)
    a = ap.parse_args()
    a.f(a)


if __name__ == "__main__":
    main()
