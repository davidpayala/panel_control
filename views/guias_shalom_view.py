"""Seguimiento → 🧾 GUÍAS SHALOM: guías leídas de las fotos del grupo «Seguimiento shalom».

- Por revisar: las que el proceso automático no pudo enviar solo (con la venta a elegir a mano).
- Por pagar en Shalom: Nro. de orden y código listos para copiar (paso 7, manual).
- Enviadas: historial reciente.
"""
import json

import pandas as pd
import streamlit as st
from sqlalchemy import text

from database import engine
import guias_shalom


def _foto(conn, id_mensaje):
    b = conn.execute(text("SELECT archivo_data FROM mensajes_grupo WHERE id_mensaje = :m"), {"m": id_mensaje}).scalar()
    return bytes(b) if b else None


def _ventas_por_registrar(conn):
    """Ventas por agencia Shalom de los últimos días, con el cliente aún en la etapa de venta,
    que todavía no se registraron en Shalom."""
    return pd.read_sql(text("""
        SELECT v.id_venta, v.fecha_venta, c.nombre_corto, c.estado
        FROM ventas v JOIN clientes c ON c.id_cliente = v.id_cliente
        JOIN etapascliente e ON LOWER(TRIM(e.subgrupo)) = LOWER(TRIM(c.estado)) AND e.grupo ILIKE 'etapa 2'
        WHERE v.anulado = FALSE AND v.tipo_envio ILIKE 'agencia%'
          AND v.fecha_venta >= NOW() - INTERVAL '10 days'
          AND v.id_venta = (SELECT MAX(v2.id_venta) FROM ventas v2 WHERE v2.id_cliente = v.id_cliente AND v2.anulado = FALSE)
          AND EXISTS (SELECT 1 FROM direcciones d WHERE d.id_cliente = v.id_cliente AND d.activo
                      AND COALESCE(d.agencia_nombre, '') ILIKE '%shalom%')
          AND NOT EXISTS (SELECT 1 FROM shalom_registros r WHERE r.id_venta = v.id_venta
                          AND r.estado IN ('registrado', 'omitido', 'prueba'))
        ORDER BY v.id_venta
    """), conn)


def _opciones(vid, base):
    """Lo que se eligió en el panel para esta venta (tamaño, contraentrega, aéreo); por defecto, lo calculado."""
    ss = st.session_state
    contra = ss.get(f"contra_{vid}", bool(base.get("cobro")))
    monto = ss.get(f"monto_{vid}", float(base.get("cobro") or base.get("productos") or 0))
    return {"caja": ss.get(f"caja_{vid}", base.get("caja_sugerida")),
            "cobro": float(monto or 0) if contra else 0.0,
            "aereo": bool(ss.get(f"aereo_{vid}", base.get("aereo_web", False))),
            "origen": ss.get(f"origen_{vid}"),
            "destino": ss.get(f"dest_tmp_{vid}")}


def _lanzar(ids, opciones=None):
    """Corre el registro en segundo plano (el navegador tarda ~1 min por venta)."""
    import subprocess, os, sys
    raiz = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    os.makedirs(os.path.expanduser("~/logs_guias"), exist_ok=True)
    log = open(os.path.expanduser("~/logs_guias/shalom_registro.log"), "a")
    import json as _json
    cmd = [sys.executable, "-u", os.path.join(raiz, "shalom_registro.py"), "--ventas", ",".join(map(str, ids))]
    if opciones:
        cmd += ["--opciones", _json.dumps({str(k): v for k, v in opciones.items() if k in ids})]
    subprocess.Popen(cmd, cwd=raiz, stdout=log, stderr=log, start_new_session=True)


def _por_confirmar():
    """Direcciones Shalom de clientes sin agencia exacta: se eligen una vez y quedan para las próximas ventas."""
    import shalom_registro as sr
    from views import agencia_shalom
    with engine.connect() as conn:
        df = pd.read_sql(text("""
            SELECT d.id_direccion, c.nombre_corto, d.sede_entrega,
                   (SELECT MAX(v.fecha_venta) FROM ventas v WHERE v.id_cliente = d.id_cliente AND NOT v.anulado) AS ultima
            FROM direcciones d JOIN clientes c ON c.id_cliente = d.id_cliente
            WHERE d.activo AND d.tipo_envio = 'AGENCIA' AND COALESCE(d.agencia_nombre, '') ILIKE '%shalom%'
              AND d.shalom_destino IS NULL
            ORDER BY ultima DESC NULLS LAST
        """), conn)
    if df.empty:
        return
    with st.expander(f"🏢 Agencias por confirmar: {len(df)} clientes con agencia Shalom escrita a mano que no pude asignar solo"):
        st.caption("Elige la agencia exacta una vez y queda guardada: la próxima venta de ese cliente se registra sin preguntar. "
                   "Arriba están los que compraron más recientemente.")
        lista = sr.terminales()
        for _, r in df.head(25).iterrows():
            sug = [n for _, n in sr.sugerir_destinos(r['sede_entrega'] or '', lista, n=5)]
            ultima = f" · última compra {r['ultima']:%d/%m/%Y}" if pd.notna(r['ultima']) else ""
            st.markdown(f"**{r['nombre_corto']}** — escribió: _{r['sede_entrega'] or '—'}_{ultima}")
            ag = agencia_shalom.selector(f"conf_dir_{int(r['id_direccion'])}", None, sugeridas=sug,
                                         label="Agencia exacta (las sugeridas van primero):")
            if ag:
                with engine.begin() as conn:
                    conn.execute(text("""UPDATE direcciones SET shalom_destino = :d, shalom_destino_auto = FALSE
                                         WHERE id_direccion = :i"""), {"d": ag['nombre'], "i": int(r['id_direccion'])})
                st.rerun()
        if len(df) > 25:
            st.caption(f"… y {len(df) - 25} más (aparecen al ir confirmando).")


def render_registro():
    import shalom_registro as sr
    sr.asegurar_tablas()
    st.markdown("#### 📦 Registrar en Shalom")
    with engine.connect() as conn:
        df = _ventas_por_registrar(conn)
        ultimos = pd.read_sql(text("""
            SELECT DISTINCT ON (id_venta) id_venta, estado, detalle, actualizado FROM shalom_registros
            ORDER BY id_venta, id DESC
        """), conn).set_index('id_venta')
        planes, bases, opciones = {}, {}, {}
        for vid in df['id_venta'].tolist():
            try:
                bases[vid] = sr.plan(conn, int(vid))
                opciones[vid] = _opciones(vid, bases[vid])
                planes[vid] = sr.plan(conn, int(vid), opciones[vid])
            except Exception as e:
                bases[vid], opciones[vid], planes[vid] = {}, {}, {"problemas": [str(e)]}
        recientes = pd.read_sql(text("""
            SELECT r.id_venta, c.nombre_corto, r.estado, r.detalle, r.actualizado
            FROM shalom_registros r JOIN ventas v ON v.id_venta = r.id_venta JOIN clientes c ON c.id_cliente = v.id_cliente
            WHERE r.estado IN ('registrado', 'en_proceso') AND r.actualizado > NOW() - INTERVAL '2 days'
            ORDER BY r.id DESC
        """), conn)

    en_proceso = recientes[recientes['estado'] == 'en_proceso']
    if not en_proceso.empty:
        st.info(f"⏳ Registrando en Shalom: {', '.join(en_proceso['nombre_corto'].astype(str))} (≈1 min cada una). "
                "Pulsa 🔄 Recargar Datos para ver el resultado.")
    if df.empty:
        st.caption("No hay ventas por agencia Shalom esperando registro (clientes en etapa de venta, últimos 10 días).")
    else:
        listas = [vid for vid, pl in planes.items() if not pl.get("problemas")
                  and not (vid in ultimos.index and ultimos.loc[vid, 'estado'] == 'en_proceso')]
        if listas and st.button("🚀 Registrar en Shalom la venta lista" if len(listas) == 1 else f"🚀 Registrar en Shalom las {len(listas)} ventas listas", type="primary"):
            _lanzar(listas, opciones)
            st.rerun()
        lista_agencias = [t["nombre"] for t in sr.terminales()]
        for _, row in df.iterrows():
            vid = int(row['id_venta'])
            pl = planes[vid]
            with st.container(border=True):
                base = bases.get(vid, {})
                c1, c2 = st.columns([70, 30])
                c1.markdown(f"**{row['nombre_corto']}** · venta {vid} del {row['fecha_venta']:%d/%m} · "
                            f"{pl.get('declara', '?').split(' (')[0]} · clave {pl.get('clave') or '—'}  \n"
                            f"Recibe: {pl.get('receptor') or '—'} · DNI {pl.get('dni') or '—'} · cel. {pl.get('telefono') or '—'}  \n"
                            f"Sede escrita: _{pl.get('sede') or '—'}_")
                if vid in ultimos.index and ultimos.loc[vid, 'estado'] in ('revisar', 'error'):
                    c1.warning(f"Último intento: {ultimos.loc[vid, 'detalle']}")
                for prob in pl.get("problemas", []):
                    c1.caption(f"⚠️ {prob}")
                if base:
                    # --- destino: agencia exacta (elegida al registrar la venta) + aéreo; origen ---
                    from views import agencia_shalom
                    ags = agencia_shalom.agencias()
                    if pl.get("id_direccion") and ags:
                        a_dest = ags.get(pl.get('destino'))                 # la de ESTE envío
                        a_hab = ags.get(pl.get('destino_habitual')) if pl.get('destino_habitual') else None
                        d1, d2 = c1.columns([78, 22])
                        nueva, solo_esta = None, False
                        if pl.get('destino_confirmado'):
                            d1.markdown(f"🏢 **{agencia_shalom.etiqueta(a_hab) if a_hab else str(pl['destino_habitual']).split(' / ')[-1]}**"
                                        + ("" if a_hab else "  ⚠️ _no figura ahora como destino en Shalom_"))
                            if pl.get('destino_auto'):
                                d1.caption(f"🤖 La asignó el panel según lo que escribió el cliente («{pl.get('sede') or '—'}»). "
                                           "Si no es, cámbiala abajo.")
                            if pl.get('destino_temporal'):
                                d1.warning(f"Solo para este envío → **{agencia_shalom.etiqueta(a_dest) if a_dest else pl['destino']}** "
                                           "(la habitual del cliente no cambia).")
                                if d1.button("↩️ Volver a la agencia habitual", key=f"tmp_off_{vid}"):
                                    for k in (f"dest_tmp_{vid}", f"dest_{vid}", f"tmp_chk_{vid}"):
                                        st.session_state.pop(k, None)
                                    st.rerun()
                            with d1.expander("Cambiar agencia de destino", expanded=not a_hab):
                                solo_esta = st.checkbox("Solo para este envío (ej. la agencia está desactivada temporalmente)",
                                                        key=f"tmp_chk_{vid}", value=(not a_hab) or bool(pl.get('destino_temporal')))
                                nueva = agencia_shalom.selector(f"dest_{vid}", pl.get('destino_temporal') or pl['destino_habitual'], ayuda=False)
                        else:
                            if pl.get('destino'):
                                d1.caption(f"Sugerida por lo que escribió el cliente («{pl.get('sede') or '—'}»): confírmala o cámbiala.")
                            nueva = agencia_shalom.selector(f"dest_{vid}", pl.get('destino'), cont=d1)
                            if nueva and nueva['nombre'] == pl.get('destino') and d1.button("✔️ Es correcta", key=f"conf_{vid}"):
                                nueva = dict(nueva, _confirmar=True)
                        if nueva and solo_esta:
                            if nueva['nombre'] != pl.get('destino'):
                                st.session_state[f"dest_tmp_{vid}"] = nueva['nombre']
                                st.rerun()
                        elif nueva and (nueva['nombre'] != (pl.get('destino_habitual') or pl.get('destino')) or nueva.get('_confirmar')):
                            st.session_state.pop(f"dest_tmp_{vid}", None)
                            with engine.begin() as conn:
                                conn.execute(text("UPDATE direcciones SET shalom_destino_auto = FALSE, shalom_destino = :d, sede_entrega = :s WHERE id_direccion = :i"),
                                             {"d": nueva['nombre'], "s": agencia_shalom.sede_texto(nueva), "i": int(pl['id_direccion'])})
                            st.rerun()
                        d2.write("")
                        d2.checkbox("✈️ Aéreo", key=f"aereo_{vid}", value=bool(base.get('aereo_web')),
                                    disabled=not (a_dest and a_dest.get('aereo')),
                                    help="Normalmente va terrestre. Márcalo solo si quieres la opción aérea de esa agencia.")
                    origenes = agencia_shalom.agencias(origen=True)
                    if origenes:
                        lista_o = list(origenes)
                        c1.selectbox("📤 Lugar de envío (origen):", lista_o,
                                     index=lista_o.index(sr.ORIGEN) if sr.ORIGEN in lista_o else 0,
                                     format_func=lambda n: agencia_shalom.etiqueta(origenes[n])
                                     + ("  ⭐ (por defecto)" if n == sr.ORIGEN else ""), key=f"origen_{vid}")
                    # --- tamaño del paquete y contraentrega ---
                    e1, e2, e3 = c1.columns([36, 30, 34])
                    e1.selectbox("Tamaño del paquete:", sr.CAJAS, index=sr.CAJAS.index(base['caja_sugerida']),
                                 format_func=lambda c: c.replace("Caja Paquete ", "Paquete ")
                                 + (" (sugerido)" if c == base['caja_sugerida'] else ""), key=f"caja_{vid}")
                    contra = e2.toggle("💰 Contraentrega", value=bool(base.get('cobro')), key=f"contra_{vid}",
                                       help="Activa el cobro seguro de Shalom")
                    if contra:
                        e3.number_input("Cobro seguro (S/):", min_value=0.0, step=1.0, key=f"monto_{vid}",
                                        value=float(base.get('cobro') or base.get('productos') or 0),
                                        help=f"Productos sin envío: S/{sr._monto(base.get('productos'))}")
                    if contra != bool(base.get('contraentrega_venta')):
                        c1.caption("✏️ En la venta figura " + ("pagado" if base.get('contraentrega_venta') is False else "con saldo por cobrar")
                                   + ". Se registrará como marcaste aquí, y el recordatorio de la guía usará este dato.")
                    destino_txt = (pl.get('destino_final') or 'sin elegir').split(' / ')[-1]
                    origen_txt = "" if pl.get('origen') == sr.ORIGEN else f"desde {str(pl.get('origen')).split(' / ')[-1]} "
                    c1.markdown(f"→ {origen_txt}a **{destino_txt}** · {pl.get('caja', '?').replace('Caja Paquete ', 'Paquete ')}"
                                + (f" · cobro seguro S/{sr._monto(pl['cobro'])}" if pl.get('cobro') else " · sin cobro seguro"))
                proceso = vid in ultimos.index and ultimos.loc[vid, 'estado'] == 'en_proceso'
                if c2.button("⏳ Registrando..." if proceso else "📦 Registrar en Shalom", key=f"reg_{vid}",
                             use_container_width=True, disabled=bool(pl.get("problemas")) or proceso):
                    _lanzar([vid], {vid: opciones.get(vid)})
                    st.rerun()
                if c2.button("🙈 No registrar", key=f"omit_{vid}", use_container_width=True,
                             help="La sacas de esta lista (por ejemplo si ya la registraste a mano)"):
                    with engine.begin() as conn:
                        conn.execute(text("INSERT INTO shalom_registros (id_venta, estado, detalle) VALUES (:v, 'omitido', 'Quitado de la lista')"),
                                     {"v": vid})
                    st.rerun()
    _por_confirmar()
    hechos = recientes[recientes['estado'] == 'registrado']
    if not hechos.empty:
        with st.expander(f"✅ Registradas en Shalom (últimos 2 días): {len(hechos)}"):
            for _, r in hechos.iterrows():
                st.markdown(f"**{r['nombre_corto']}** · {r['detalle']}")
    st.divider()


def render_seguimiento_envios():
    """Envíos Shalom en seguimiento (rastreo_shalom.py, lun-sáb 8:00 y 17:00) con opción de corregir el código."""
    import subprocess, sys, os, ast
    try:
        import rastreo_shalom
        rastreo_shalom.asegurar_tabla()
    except Exception as e:
        st.caption(f"Seguimiento no disponible: {e}")
        return
    with engine.connect() as conn:
        df = pd.read_sql(text("""
            SELECT r.nro_orden, r.codigo, r.estado, r.detalle, r.desde, r.actualizado, r.aviso_destino, r.agradecido,
                   r.alerta_codigo, r.pago_estado, r.pago_monto, c.nombre_corto
            FROM shalom_rastreo r LEFT JOIN clientes c ON c.id_cliente = r.id_cliente
            WHERE r.agradecido IS NULL OR r.agradecido > NOW() - INTERVAL '3 days'
            ORDER BY (r.estado = 'error') DESC, r.agradecido IS NOT NULL, r.creado DESC
        """), conn)
    malos = int((df['estado'] == 'error').sum()) if not df.empty else 0
    titulo = f"📍 Envíos en seguimiento ({int(df['agradecido'].isna().sum()) if not df.empty else 0})" + (f" · ⚠️ {malos} con código a revisar" if malos else "")
    with st.expander(titulo, expanded=bool(malos)):
        st.caption("Se revisan en shalom.com.pe/rastrea de lunes a sábado a las 8 am y 5 pm: «En destino» → aviso al cliente; "
                   "«Entregado» → agradecimiento y pasa a «Sin empezar». Si Shalom cambia el N° de orden o el código, corrígelo aquí.")
        if df.empty:
            st.caption("No hay envíos en seguimiento.")
        iconos = {"En origen": "📦", "En tránsito": "🚚", "En destino": "🏢", "Entregado": "✅", "error": "⚠️"}
        for _, r in df.iterrows():
            c1, c2 = st.columns([75, 25])
            est = r['estado'] or "sin revisar aún"
            extra = []
            if pd.notna(r['aviso_destino']): extra.append(f"avisado de llegada {r['aviso_destino']:%d/%m %H:%M}")
            if pd.notna(r['agradecido']): extra.append(f"agradecido {r['agradecido']:%d/%m %H:%M}")
            if r.get('pago_estado') == 'pagado': extra.append("💳 envío pagado")
            elif r.get('pago_estado') == 'pendiente':
                extra.append(f"⚠️ envío SIN PAGAR" + (f" S/ {float(r['pago_monto']):.2f}" if pd.notna(r['pago_monto']) else ""))
            c1.markdown(f"{iconos.get(est, '•')} **{r['nombre_corto'] or '—'}** · N° {r['nro_orden']} · código {r['codigo']} · **{est}**"
                        + (f"  \n<span style='font-size:12px;color:#777;'>{str(r['detalle'] or '').splitlines()[0][:120]}"
                           f"{' · ' + r['desde'] if pd.notna(r['desde']) and r['desde'] else ''}"
                           f"{' · ' + ' · '.join(extra) if extra else ''}</span>" if (r['detalle'] or extra or r['desde']) else ""),
                        unsafe_allow_html=True)
            with c2.popover("✏️ Cambiar código", use_container_width=True):
                with st.form(f"cod_{r['nro_orden']}", border=False):
                    nn = st.text_input("N° de orden nuevo", r['nro_orden'])
                    cn = st.text_input("Código nuevo", r['codigo'])
                    if st.form_submit_button("Guardar y verificar en Shalom", type="primary", use_container_width=True):
                        raiz = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
                        with st.spinner("Consultando Shalom (unos 15 segundos)…"):
                            pr = subprocess.run([sys.executable, os.path.join(raiz, "rastreo_shalom.py"), "--actualizar",
                                                 str(r['nro_orden']), nn.strip(), cn.strip()],
                                                capture_output=True, text=True, timeout=180, cwd=raiz)
                        ult = (pr.stdout.strip().splitlines() or [""])[-1]
                        try:
                            res = ast.literal_eval(ult)
                        except Exception:
                            res = ("error", (pr.stderr or ult)[-200:], None)
                        if res and res[0] != "error":
                            st.session_state['aviso_rastreo'] = f"✅ Código actualizado: Shalom dice «{res[0]}». {str(res[1] or '').splitlines()[0] if res[1] else ''}"
                        else:
                            st.session_state['aviso_rastreo'] = f"❌ No se guardó: {res[1] if res else 'sin respuesta'}"
                        st.rerun()
        if st.session_state.get('aviso_rastreo'):
            st.info(st.session_state.pop('aviso_rastreo'))


def render_guias():
    guias_shalom.asegurar_tabla()
    render_registro()
    render_seguimiento_envios()
    st.markdown("#### 🧾 Guías")
    st.caption("Sube la foto de la guía al grupo de WhatsApp «Seguimiento shalom». En menos de un minuto se lee, se envía "
               "al cliente con su clave (y el recordatorio si es contraentrega), se cambia su estado y te avisa en el grupo. "
               "Si algo no cuadra, aparece aquí abajo para revisarlo.")

    with engine.connect() as conn:
        df = pd.read_sql(text("""
            SELECT g.*, c.nombre_corto,
                   (SELECT r.monto_envio FROM shalom_registros r WHERE r.nro_orden = g.nro_orden AND r.estado = 'registrado'
                    ORDER BY r.id DESC LIMIT 1) AS monto_envio
            FROM guias_agencia g LEFT JOIN clientes c ON c.id_cliente = g.id_cliente
            WHERE g.estado IN ('revisar', 'pendiente') OR (g.estado = 'enviada' AND (NOT g.pagado_shalom OR g.enviado > NOW() - INTERVAL '7 days'))
            ORDER BY g.id DESC
        """), conn)

    # ---------- POR REVISAR ----------
    revisar = df[df['estado'] == 'revisar']
    en_cola = df[df['estado'] == 'pendiente']
    st.markdown(f"#### ⚠️ Por revisar ({len(revisar)})" + (f" · ⏳ {len(en_cola)} leyéndose" if len(en_cola) else ""))
    if revisar.empty:
        st.caption("Nada por revisar.")
    else:
        with engine.connect() as conn:
            ventas = guias_shalom.ventas_sin_guia(conn)
        opciones = {v['id_venta']: f"{v['nombre_corto']} · venta {v['id_venta']} del {v['fecha_venta']:%d/%m} · clave {v['clave_seguridad'] or '—'}"
                                   f"{' · cobrar S/' + guias_shalom._monto(v['pendiente']) if float(v['pendiente'] or 0) > 0 else ''}"
                    for v in ventas}
        for _, g in revisar.iterrows():
            datos = g['datos'] if isinstance(g['datos'], dict) else (json.loads(g['datos']) if g['datos'] else {})
            with st.container(border=True):
                c_img, c_info = st.columns([25, 75])
                with engine.connect() as conn:
                    foto = _foto(conn, int(g['id_mensaje_grupo']))
                if foto:
                    c_img.image(foto, use_container_width=True)
                with c_info:
                    st.warning(g['motivo'] or "Revisar")
                    st.markdown(f"**Nro. orden:** {g['nro_orden'] or '?'} · **Código:** {g['codigo'] or '?'}  \n"
                                f"**Destinatario:** {datos.get('destinatario_nombre') or '?'} · DNI {datos.get('destinatario_dni') or '?'} · "
                                f"Tel. {datos.get('destinatario_telefono') or '?'}  \n**Destino:** {datos.get('destino') or '?'}")
                    ids = list(opciones)
                    defecto = ids.index(int(g['id_venta'])) if pd.notna(g['id_venta']) and int(g['id_venta']) in ids else None
                    elegida = st.selectbox("Venta a la que corresponde:", ids, index=defecto, format_func=opciones.get,
                                           placeholder="Elige la venta...", key=f"gv_{g['id']}")
                    c1, c2, c3 = st.columns(3)
                    nro = c1.text_input("Nro. orden", g['nro_orden'] or "", key=f"gn_{g['id']}")
                    cod = c2.text_input("Código", g['codigo'] or "", key=f"gc_{g['id']}")
                    b1, b2, b3 = st.columns(3)
                    if b1.button("📤 Enviar al cliente", type="primary", key=f"ge_{g['id']}", use_container_width=True,
                                 disabled=not elegida or not nro or not cod):
                        with engine.begin() as conn:
                            conn.execute(text("UPDATE guias_agencia SET nro_orden = :n, codigo = :c WHERE id = :i"),
                                         {"n": nro.strip(), "c": cod.strip().upper(), "i": int(g['id'])})
                        try:
                            st.session_state['aviso_guias'] = guias_shalom.enviar_guia(int(g['id']), int(elegida))
                        except Exception as e:
                            st.session_state['aviso_guias'] = f"❌ No se pudo enviar: {e}"
                        st.rerun()
                    if b2.button("🔁 Volver a leer", key=f"gr_{g['id']}", use_container_width=True):
                        with engine.begin() as conn:
                            conn.execute(text("UPDATE guias_agencia SET estado = 'pendiente', intentos = 0 WHERE id = :i"), {"i": int(g['id'])})
                        st.rerun()
                    if b3.button("🗑️ Descartar", key=f"gd_{g['id']}", use_container_width=True,
                                 help="No es una guía o ya la enviaste tú"):
                        with engine.begin() as conn:
                            conn.execute(text("UPDATE guias_agencia SET estado = 'descartada' WHERE id = :i"), {"i": int(g['id'])})
                        st.rerun()
    if st.session_state.get('aviso_guias'):
        st.info(st.session_state.pop('aviso_guias'))

    # ---------- POR PAGAR EN SHALOM ----------
    por_pagar = df[(df['estado'] == 'enviada') & (~df['pagado_shalom'])]
    st.markdown(f"#### 💳 Por pagar en Shalom ({len(por_pagar)})")
    if por_pagar.empty:
        st.caption("No hay envíos pendientes de pago.")
    for _, g in por_pagar.iterrows():
        c1, c2, c3, c4 = st.columns([30, 25, 20, 25])
        c1.markdown(f"**{g['nombre_corto'] or ''}**"
                    + (f" · 💵 pagar S/{float(g['monto_envio']):.2f}" if pd.notna(g['monto_envio']) else "")
                    + f"  \n<span style='font-size:12px;color:#777;'>{g['enviado']:%d/%m %H:%M}"
                    f"{' · contraentrega S/' + guias_shalom._monto(g['monto_cobro']) if float(g['monto_cobro'] or 0) > 0 else ''}</span>",
                    unsafe_allow_html=True)
        c2.code(g['nro_orden'] or "", language=None)
        c3.code(g['codigo'] or "", language=None)
        if c4.button("✅ Pagado", key=f"gp_{g['id']}", use_container_width=True):
            with engine.begin() as conn:
                conn.execute(text("UPDATE guias_agencia SET pagado_shalom = TRUE WHERE id = :i"), {"i": int(g['id'])})
            st.rerun()

    # ---------- ENVIADAS ----------
    enviadas = df[df['estado'] == 'enviada']
    with st.expander(f"✅ Enviadas en los últimos 7 días ({len(enviadas)})"):
        if enviadas.empty:
            st.caption("Todavía no hay guías enviadas.")
        else:
            vista = enviadas[['enviado', 'nombre_corto', 'nro_orden', 'codigo', 'monto_cobro', 'pagado_shalom']].rename(columns={
                'enviado': 'Enviada', 'nombre_corto': 'Cliente', 'nro_orden': 'Nro. orden', 'codigo': 'Código',
                'monto_cobro': 'Contraentrega S/', 'pagado_shalom': 'Pagado en Shalom'})
            st.dataframe(vista, hide_index=True, use_container_width=True)
