"""🎁 Recap de Navidad para clientes de lentes (pedido del usuario el 16-dic-2026).

A cada cliente que compró lentes Natural/Fantasía bien registrados (SKU en `variantes`, con foto) en una
venta no anulada se le envía, por el WhatsApp de lentes (sesión `default`), un video con sus lentes,
agradecimiento, saludo de Navidad y Año Nuevo y «te esperamos el próximo año».

Solo compras del año `anio` (ajustes). Uso:
  recap_navidad.py --listas                  Excel de revisión (incluidos, excluidos, texto libre, solo accesorios)
  recap_navidad.py --muestra ID [--a TEL]    genera el video de ese cliente y lo manda a TEL (prueba)

Config en ajustes 'recap_navidad' (JSON): revendedores (ids con mensaje distinto), anio.
"""
import argparse
import datetime
import json
import os
import re
import sys
from types import SimpleNamespace

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import pandas as pd
from sqlalchemy import text

from database import engine

SESION = 'default'
DIR_SALIDA = os.path.expanduser('~/recap_navidad')
CONFIG_DEFECTO = {
    'anio': 2026, 'revendedores': [971],
    'activo': False,                    # el cron --enviar solo manda si está en True
    'pausar_marketing_lentes': False,   # bot_marketing.py: sin ofertas ni zombis en Lentes
    'por_tanda': 1,                     # videos por corrida del cron (cada 30 min)
    'hora_inicio': '09:00', 'hora_fin': '21:00',
    'fiestas_desde': '2026-12-26',      # desde esta fecha: «¡Felices fiestas!» en video y texto
    'desde': '',                        # AAAA-MM-DD: no envía (ni pausa el marketing) antes de esta fecha
}
CATEGORIAS = ('Estilo Natural', 'Estilo Fantasía')


def config():
    with engine.connect() as c:
        v = c.execute(text("SELECT valor FROM ajustes WHERE clave='recap_navidad'")).scalar()
    cfg = dict(CONFIG_DEFECTO)
    if v:
        try:
            cfg.update(json.loads(v))
        except ValueError:
            pass
    return cfg


# ------------------------------------------------------------------ datos
SQL_LINEAS = """
SELECT v.id_cliente, v.id_venta, v.fecha_venta, d.sku, d.descripcion, d.cantidad,
       va.sku AS sku_ok, p.id_producto, p.categoria, p.marca, p.modelo, p.nombre AS nombre_prod,
       p.color_principal, COALESCE(foto_publica(va.url_imagen), foto_publica(p.url_imagen)) AS imagen
FROM detalleventa d
JOIN ventas v USING (id_venta)
LEFT JOIN variantes va ON va.sku = d.sku
LEFT JOIN productos p ON p.id_producto = va.id_producto
WHERE NOT COALESCE(v.anulado, FALSE) AND EXTRACT(YEAR FROM v.fecha_venta) = :anio   -- solo compras del año del recap
"""

SQL_CLIENTES = """
SELECT c.id_cliente, c.nombre_corto, c.nombre, c.nombre_ia, c.activo, c.excluir_publicidad, c.es_conflictivo,
       COALESCE(
         (SELECT COALESCE(NULLIF(TRIM(t.telefono), ''), t.lid) FROM telefonoscliente t
           WHERE t.id_cliente = c.id_cliente AND t.activo ORDER BY t.es_principal DESC, t.id_telefono LIMIT 1),
         NULLIF(TRIM(c.telefono), '')) AS telefono
FROM clientes c
"""


def primer_nombre(row):
    for campo in ('nombre_ia', 'nombre', 'nombre_corto'):
        v = row.get(campo) or ''
        limpio = re.sub(r"[^A-Za-zÁÉÍÓÚÜÑáéíóúüñ' ]", ' ', v).split()
        if limpio and len(limpio[0]) >= 2:
            return limpio[0].capitalize()
    return ''


def titulo_lente(r):
    marca = (r['marca'] or '').strip()
    if marca.lower() in ('otros', 'otro') or ',' in marca:      # «Meetone, FreshLady»: marca dudosa, se omite
        marca = ''
    titulo = ' '.join(x for x in (marca, (r['modelo'] or '').strip()) if x) or (r['nombre_prod'] or r['sku'])
    return titulo, (r['nombre_prod'] or '').strip()


def cargar(anio):
    with engine.connect() as c:
        lineas = pd.read_sql(text(SQL_LINEAS), c, params={"anio": anio})
        clientes = pd.read_sql(text(SQL_CLIENTES), c)
    return lineas, clientes.set_index('id_cliente')


def lentes_por_cliente(lineas):
    """{id_cliente: [modelos ordenados por cantidad y recencia]} solo con lentes bien registrados."""
    ok = lineas[lineas.sku_ok.notna() & lineas.categoria.isin(CATEGORIAS) & lineas.imagen.notna()]
    out = {}
    for idc, g in ok.groupby('id_cliente'):
        mods = (g.sort_values('fecha_venta')
                 .groupby('id_producto')
                 .agg(cantidad=('cantidad', 'sum'), ultima=('fecha_venta', 'max'), sku=('sku', 'last'),
                      imagen=('imagen', 'last'), marca=('marca', 'last'), modelo=('modelo', 'last'),
                      nombre_prod=('nombre_prod', 'last'), categoria=('categoria', 'last'))
                 .reset_index()
                 .sort_values(['cantidad', 'ultima'], ascending=False))
        out[int(idc)] = mods.to_dict('records')
    return out


def destinatarios(cfg=None):
    """(incluidos, excluidos): listas de dicts con cliente, teléfono, modelos y motivo."""
    cfg = cfg or config()
    lineas, clientes = cargar(cfg["anio"])
    por_cliente = lentes_por_cliente(lineas)
    inc, exc = [], []
    for idc, mods in por_cliente.items():
        if idc not in clientes.index:
            continue
        c = clientes.loc[idc]
        motivo = []
        if c.activo is False or c.activo == False:  # noqa: E712 (puede venir None)
            motivo.append('inactivo')
        if bool(c.excluir_publicidad):
            motivo.append('excluir publicidad')
        if bool(c.es_conflictivo):
            motivo.append('conflictivo')
        if not c.telefono:
            motivo.append('sin teléfono')
        d = {'id_cliente': idc, 'cliente': c.nombre_corto, 'nombre_video': primer_nombre(c.to_dict()),
             'telefono': c.telefono, 'modelos': mods,
             'tipo': 'revendedor' if idc in cfg['revendedores'] else 'normal',
             'ultima_compra': max(m['ultima'] for m in mods).date()}
        if motivo:
            d['motivo'] = ', '.join(motivo)
            exc.append(d)
        else:
            inc.append(d)
    return inc, exc, lineas, clientes


# ------------------------------------------------------------------ listas de revisión
ACCESORIO = re.compile(r'aplicador|pinza|estuche|l[ií]quido|lavador|solucion|solución|gotas|ventosa', re.I)
PARECE_LENTE = re.compile(r'\[lentes\]|\(\s*[-+]?\d+[.,]\d+\s*\)|lente|pupilente|hidrocor|manson|aurora|freshlady|meetone|medida|sepia|cosplay|natural|fantas[ií]a', re.I)


def exportar_listas():
    cfg = config()
    inc, exc, lineas, clientes = destinatarios(cfg)
    ids_inc = {d['id_cliente'] for d in inc}

    def nombres(mods, maximo=None):
        return ' · '.join(f"{titulo_lente(m)[0]} {titulo_lente(m)[1]} ({m['sku']})" for m in mods[:maximo])

    def cli(idc, campo):
        return clientes.loc[idc, campo] if idc in clientes.index else ''

    hoja_inc = pd.DataFrame([{
        'id_cliente': d['id_cliente'], 'cliente': d['cliente'], 'nombre en el video': d['nombre_video'] or '(sin nombre)',
        'teléfono': d['telefono'], 'mensaje': d['tipo'], 'modelos': len(d['modelos']),
        'en el video (máx. 6)': nombres(d['modelos'], 6), 'última compra': d['ultima_compra']} for d in inc]
    ).sort_values('última compra', ascending=False)

    hoja_exc = pd.DataFrame([{
        'id_cliente': d['id_cliente'], 'cliente': d['cliente'], 'teléfono': d['telefono'], 'motivo': d['motivo'],
        'modelos': len(d['modelos']), 'lentes comprados': nombres(d['modelos']), 'última compra': d['ultima_compra']}
        for d in exc]).sort_values('motivo')

    libre = lineas[lineas.sku_ok.isna()].copy()
    libre['tipo'] = libre.descripcion.fillna('').map(
        lambda s: 'accesorio de lentes' if ACCESORIO.search(s) else ('parece lente' if PARECE_LENTE.search(s) else 'otro'))
    hoja_libre = pd.DataFrame({
        'id_venta': libre.id_venta, 'fecha': libre.fecha_venta.dt.date, 'id_cliente': libre.id_cliente,
        'cliente': libre.id_cliente.map(lambda i: cli(i, 'nombre_corto')),
        'teléfono': libre.id_cliente.map(lambda i: cli(i, 'telefono')),
        'descripción escrita': libre.descripcion, 'sku escrito': libre.sku, 'cantidad': libre.cantidad,
        'tipo (estimado)': libre.tipo,
        '¿ya recibe el video por otro lente?': libre.id_cliente.map(lambda i: 'sí' if i in ids_inc else 'NO'),
    }).sort_values(['tipo (estimado)', 'fecha'], ascending=[False, False])

    # Solo accesorios: compraron algo de categoría Accesorios de lentes y ningún lente bien registrado
    con_lente = {d['id_cliente'] for d in inc + exc}
    acc = lineas[lineas.sku_ok.notna() & (lineas.categoria == 'Accesorios')]
    acc = acc[~acc.id_cliente.isin(con_lente)]
    hoja_acc = (acc.groupby('id_cliente')
                .agg(compras=('id_venta', 'nunique'), productos=('descripcion', lambda s: ' · '.join(sorted(set(s.fillna(''))))),
                     ultima=('fecha_venta', 'max'))
                .reset_index())
    hoja_acc.insert(1, 'cliente', hoja_acc.id_cliente.map(lambda i: cli(i, 'nombre_corto')))
    hoja_acc.insert(2, 'teléfono', hoja_acc.id_cliente.map(lambda i: cli(i, 'telefono')))
    hoja_acc['ultima'] = hoja_acc.ultima.dt.date

    resumen = pd.DataFrame([
        ('Reciben el video', len(inc)),
        ('   · mensaje normal', sum(d['tipo'] == 'normal' for d in inc)),
        ('   · mensaje de revendedor', sum(d['tipo'] == 'revendedor' for d in inc)),
        ('Excluidos (inactivo / excluir publicidad / conflictivo / sin teléfono)', len(exc)),
        ('Líneas de venta en texto libre (sin SKU válido)', len(hoja_libre)),
        ('   · parecen lente', int((libre.tipo == 'parece lente').sum())),
        ('   · clientes con lente en texto libre que NO reciben video', libre[(libre.tipo == 'parece lente') & ~libre.id_cliente.isin(ids_inc)].id_cliente.nunique()),
        ('Clientes que solo compraron accesorios de lentes', len(hoja_acc)),
        ('Solo ventas no anuladas; generado', datetime.datetime.now().strftime('%d-%m-%Y %H:%M')),
    ], columns=['concepto', 'cantidad'])

    os.makedirs(DIR_SALIDA, exist_ok=True)
    ruta = os.path.join(DIR_SALIDA, f'recap_revision_{datetime.date.today():%Y%m%d}.xlsx')
    with pd.ExcelWriter(ruta, engine='openpyxl') as xw:
        for nombre, df in (('Resumen', resumen), ('Excluidos', hoja_exc), ('Texto libre', hoja_libre),
                           ('Solo accesorios', hoja_acc), ('Incluidos', hoja_inc)):
            df.to_excel(xw, sheet_name=nombre, index=False)
            ws = xw.sheets[nombre]
            ws.freeze_panes = 'A2'
            for col in ws.columns:
                largo = max(len(str(c.value or '')) for c in col[:200])
                ws.column_dimensions[col[0].column_letter].width = min(70, max(10, largo + 2))
    print(resumen.to_string(index=False))
    print(ruta)
    return ruta


# ------------------------------------------------------------------ video y mensaje
def texto_mensaje(d, anio, fiestas=False):
    n = d['nombre_video']
    deseo = 'unas felices fiestas' if fiestas else 'una feliz Navidad'
    hola = f'¡Hola {n}! 🎄✨' if n else '¡Hola! 🎄✨'
    if d['tipo'] == 'revendedor':
        return (f"{hola}\n\nGracias por elegirnos como tu proveedor de lentes este {anio}. "
                f"Fue un gusto acompañar el crecimiento de tu negocio 💙\n\n"
                f"Te deseamos {deseo} y un próspero Año Nuevo. ¡Seguimos contigo en el {anio + 1}! 🚀\n\n"
                f"— KM Lentes")
    lentes = 'los lentes que elegiste' if len(d['modelos']) > 1 else 'el lente que elegiste'
    return (f"{hola}\n\nGracias por confiar en KM Lentes este {anio}. "
            f"Te preparamos este pequeño recuerdo con {lentes} 💙\n\n"
            f"Te deseamos {deseo} y un próspero Año Nuevo. ¡Te esperamos el próximo año! 🥳")


def generar_video(d, salida, anio, fiestas=False):
    from videos import recap
    from videos.motor import descargar_imagen
    productos = []
    for m in d['modelos']:
        im = descargar_imagen(m['imagen'])
        if im is None:
            continue
        titulo, sub = titulo_lente(m)
        productos.append({'imagen': im, 'titulo': titulo, 'subtitulo': sub})
        if len(productos) >= recap.MAX_MODELOS:
            break
    if not productos:
        raise RuntimeError('ninguna foto se pudo descargar')
    return recap.generar(productos, salida, nombre=d['nombre_video'], anio=anio,
                         revendedor=d['tipo'] == 'revendedor', fiestas=fiestas, capturas=[1, 4, int(3.2 + 2.2 * len(productos)) + 1])


def enviar_video(telefono, ruta, caption, session=SESION):
    from utils import enviar_mensaje_media
    with open(ruta, 'rb') as f:
        datos = f.read()
    return enviar_mensaje_media(telefono, caption, datos, os.path.basename(ruta), 'video/mp4', session=session)


def muestra(id_cliente, telefono_destino):
    cfg = config()
    inc, exc, _, _ = destinatarios(cfg)
    d = next((x for x in inc + exc if x['id_cliente'] == id_cliente), None)
    if not d:
        sys.exit(f'El cliente {id_cliente} no tiene lentes bien registrados.')
    salida = os.path.join(DIR_SALIDA, 'muestras', f'recap_{id_cliente}.mp4')
    os.makedirs(os.path.dirname(salida), exist_ok=True)
    info = generar_video(d, salida, cfg['anio'])
    caption = texto_mensaje(d, cfg['anio'])
    print(f"Video {salida} ({info['duracion']:.1f} s, {info['musica']}, {os.path.getsize(salida) // 1024} KB)")
    print(caption)
    if telefono_destino:
        ok = enviar_video(telefono_destino, salida, caption)
        print('ENVIADO' if ok else 'ERROR AL ENVIAR')
        return ok
    return True


# ------------------------------------------------------------------ campaña: generar y enviar
def log(*a):
    print(datetime.datetime.now().strftime('%d-%m %H:%M:%S'), *a, flush=True)


def guardar_config(cambios):
    cfg = config()
    cfg.update(cambios)
    with engine.begin() as c:
        c.execute(text("INSERT INTO ajustes (clave, valor) VALUES ('recap_navidad', :v) "
                       "ON CONFLICT (clave) DO UPDATE SET valor = EXCLUDED.valor"),
                  {'v': json.dumps(cfg, ensure_ascii=False)})
    return cfg


def alertar_panel(mensaje):
    try:
        with engine.begin() as c:
            c.execute(text("INSERT INTO webhook_logs (session_name, event_type, payload) VALUES ('recap', 'ALERTA_CRITICA', :p)"),
                      {'p': json.dumps({'mensaje': f'🎁 Recap Navidad: {mensaje}', 'clave': 'recap'}, ensure_ascii=False)})
    except Exception as e:
        log('no se pudo guardar la alerta:', e)


def asegurar_tabla():
    with engine.begin() as c:
        c.execute(text("""CREATE TABLE IF NOT EXISTS recap_navidad (
            id_cliente INTEGER NOT NULL, anio INTEGER NOT NULL, telefono TEXT, tipo TEXT, nombre_video TEXT,
            skus TEXT, video TEXT, caption TEXT, estado TEXT NOT NULL DEFAULT 'pendiente', error TEXT,
            intentos INTEGER NOT NULL DEFAULT 0, enviado_en TIMESTAMP, actualizado TIMESTAMP DEFAULT NOW(),
            PRIMARY KEY (id_cliente, anio))"""))


def generar_todos(solo=None):
    """Crea/actualiza una fila por cliente incluido y renderiza los videos que falten.
    Los que ya no califican y no se enviaron quedan 'omitido'."""
    asegurar_tabla()
    cfg = config()
    anio = cfg['anio']
    inc, _, _, _ = destinatarios(cfg)
    ids = {d['id_cliente'] for d in inc}
    with engine.begin() as c:
        c.execute(text("UPDATE recap_navidad SET estado='omitido', actualizado=NOW() WHERE anio=:a "
                       "AND estado IN ('pendiente','generado','error') AND NOT (id_cliente = ANY(:ids))"),
                  {'a': anio, 'ids': list(ids)})
        previas = {r.id_cliente: r for r in c.execute(text("SELECT * FROM recap_navidad WHERE anio=:a"), {'a': anio})}
    carpeta = os.path.join(DIR_SALIDA, str(anio))
    os.makedirs(carpeta, exist_ok=True)
    hechos = errores = 0
    for d in inc:
        idc = d['id_cliente']
        if solo and idc not in solo:
            continue
        prev = previas.get(idc)
        if prev and prev.estado == 'enviado':
            continue
        skus = ','.join(m['sku'] for m in d['modelos'][:6])
        ruta = os.path.join(carpeta, f'recap_{idc}.mp4')
        caption = texto_mensaje(d, anio)
        rehacer = not (prev and prev.skus == skus and prev.nombre_video == d['nombre_video']
                       and prev.tipo == d['tipo'] and os.path.exists(ruta))
        estado, error = 'generado', None
        if rehacer:
            try:
                generar_video(d, ruta, anio)
                hechos += 1
            except Exception as e:
                estado, error = 'error', f'video: {e}'
                errores += 1
                log('❌', idc, error)
        with engine.begin() as c:
            c.execute(text("""INSERT INTO recap_navidad (id_cliente, anio, telefono, tipo, nombre_video, skus, video, caption, estado, error)
                VALUES (:i, :a, :t, :tipo, :n, :s, :v, :cap, :e, :err)
                ON CONFLICT (id_cliente, anio) DO UPDATE SET telefono=EXCLUDED.telefono, tipo=EXCLUDED.tipo,
                  nombre_video=EXCLUDED.nombre_video, skus=EXCLUDED.skus, video=EXCLUDED.video, caption=EXCLUDED.caption,
                  estado=EXCLUDED.estado, error=EXCLUDED.error, actualizado=NOW()"""),
                {'i': idc, 'a': anio, 't': d['telefono'], 'tipo': d['tipo'], 'n': d['nombre_video'], 's': skus,
                 'v': ruta, 'cap': caption, 'e': estado, 'err': error})
    log(f'generar: {hechos} videos nuevos, {errores} errores, {len(inc)} clientes incluidos')
    if errores:
        alertar_panel(f'{errores} videos no se pudieron generar (ver tabla recap_navidad)')


def enviar_tanda(forzar=False):
    """Cron cada 30 min: manda `por_tanda` videos dentro del horario, con una pausa al azar entre uno y otro."""
    import random
    import time
    asegurar_tabla()
    cfg = config()
    if not cfg.get('activo') and not forzar:
        log('campaña apagada (ajustes recap_navidad.activo=false)')
        return
    if datetime.date.today().isoformat() < (cfg.get('desde') or '') and not forzar:
        log(f'la campaña empieza el {cfg["desde"]}')
        return
    ahora = datetime.datetime.now().strftime('%H:%M')
    if not (cfg['hora_inicio'] <= ahora <= cfg['hora_fin']) and not forzar:
        log(f'fuera de horario ({cfg["hora_inicio"]}-{cfg["hora_fin"]})')
        return
    with engine.connect() as c:
        filas = c.execute(text("""SELECT r.* FROM recap_navidad r JOIN clientes cl USING (id_cliente)
            WHERE r.anio=:a AND r.estado='generado' AND cl.activo IS NOT FALSE
              AND NOT COALESCE(cl.excluir_publicidad, FALSE) AND NOT COALESCE(cl.es_conflictivo, FALSE)
            ORDER BY random() LIMIT :n"""), {'a': cfg['anio'], 'n': int(cfg['por_tanda'])}).fetchall()
        filas = [SimpleNamespace(**dict(f._mapping)) for f in filas]
        quedan_error = c.execute(text("SELECT COUNT(*) FROM recap_navidad WHERE anio=:a AND estado='error' AND intentos < 3 AND error LIKE 'envío%'"),
                                 {'a': cfg['anio']}).scalar()
    if not filas:
        if quedan_error:
            with engine.begin() as c:   # reintento: vuelven a la cola los que fallaron al enviar
                c.execute(text("UPDATE recap_navidad SET estado='generado' WHERE anio=:a AND estado='error' "
                               "AND intentos < 3 AND error LIKE 'envío%'"), {'a': cfg['anio']})
            log('sin pendientes; los envíos fallidos vuelven a la cola')
            return
        guardar_config({'activo': False, 'pausar_marketing_lentes': False})
        alertar_panel('terminó el envío. Se reactivaron las ofertas y los zombis de Lentes.')
        log('🏁 campaña terminada: activo=false y marketing de Lentes reanudado')
        return
    fiestas = datetime.date.today().isoformat() >= (cfg.get('fiestas_desde') or '9999')
    por_id = {d['id_cliente']: d for d in destinatarios(cfg)[0]} if fiestas else {}
    for k, r in enumerate(filas):
        if fiestas:                      # después de Navidad: se rehace el video con «¡Felices fiestas!»
            d = por_id.get(r.id_cliente)
            if not d:
                log('⏭️', r.id_cliente, 'ya no califica')
                continue
            ruta_f = r.video.replace('.mp4', '_fiestas.mp4')
            try:
                if not os.path.exists(ruta_f):
                    generar_video(d, ruta_f, cfg['anio'], fiestas=True)
                r.video, r.caption = ruta_f, texto_mensaje(d, cfg['anio'], fiestas=True)
            except Exception as e:
                log('❌', r.id_cliente, f'video fiestas: {e}')
                with engine.begin() as c:
                    c.execute(text("UPDATE recap_navidad SET estado='error', error=:e WHERE id_cliente=:i AND anio=:a"),
                              {'e': f'video fiestas: {e}'[:300], 'i': r.id_cliente, 'a': r.anio})
                continue
        if k:                                  # con por_tanda > 1: unos minutos entre uno y otro
            time.sleep(random.randint(60, 300))
        ok = os.path.exists(r.video) and enviar_video(r.telefono, r.video, r.caption)
        with engine.begin() as c:
            if ok:
                c.execute(text("UPDATE recap_navidad SET estado='enviado', enviado_en=NOW(), intentos=intentos+1, error=NULL "
                               "WHERE id_cliente=:i AND anio=:a"), {'i': r.id_cliente, 'a': r.anio})
                c.execute(text("""INSERT INTO mensajes (id_cliente, telefono, tipo, contenido, fecha, leido, session_name, origen_bot)
                    VALUES (:i, :t, 'SALIENTE_BOT', :c, (NOW() AT TIME ZONE 'America/Lima'), TRUE, :s, 'RECAP')"""),
                          {'i': r.id_cliente, 't': r.telefono, 'c': '🎬 [Video recap Navidad]\n' + r.caption, 's': SESION})
            else:
                c.execute(text("UPDATE recap_navidad SET estado='error', intentos=intentos+1, error='envío fallido' "
                               "WHERE id_cliente=:i AND anio=:a"), {'i': r.id_cliente, 'a': r.anio})
        log('✅' if ok else '❌', r.id_cliente, r.telefono)


def resumen():
    asegurar_tabla()
    with engine.connect() as c:
        for r in c.execute(text("SELECT estado, COUNT(*) FROM recap_navidad WHERE anio=:a GROUP BY 1 ORDER BY 1"),
                           {'a': config()['anio']}):
            print(f'{r[0]:10} {r[1]}')
    print(json.dumps(config(), ensure_ascii=False))


if __name__ == '__main__':
    ap = argparse.ArgumentParser()
    ap.add_argument('--listas', action='store_true')
    ap.add_argument('--muestra', type=int)
    ap.add_argument('--a', dest='destino')
    ap.add_argument('--generar', action='store_true')
    ap.add_argument('--enviar', action='store_true')
    ap.add_argument('--forzar', action='store_true', help='con --enviar: ignora activo y horario')
    ap.add_argument('--resumen', action='store_true')
    a = ap.parse_args()
    if a.listas:
        exportar_listas()
    if a.muestra:
        muestra(a.muestra, a.destino)
    if a.generar:
        generar_todos()
    if a.enviar:
        enviar_tanda(a.forzar)
    if a.resumen:
        resumen()
