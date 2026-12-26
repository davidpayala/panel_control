"""⚡ Respuestas clásicas: pestaña de edición (Campañas) y botón del Chat. La lógica está en respuestas.py."""
import streamlit as st

import respuestas as rp


@st.cache_resource
def _tabla_lista():
    rp.asegurar()
    return True


def _temporadas():
    import temporadas
    return {"": "Todo el año", **{p["clave"]: p["nombre"] for p in temporadas.listar()}}


# ------------------------------------------------------------------------------ Campañas
def render_tab_respuestas():
    _tabla_lista()
    st.subheader("⚡ Respuestas clásicas")
    st.caption("Textos listos para usar en el Chat. Las variables como {packs} o {hasta} se llenan solas con la promoción "
               "vigente, así no hay que corregir los precios al cambiar de temporada.")
    if aviso := st.session_state.pop("resp_aviso", None):
        st.success(aviso)
    filas = rp.listar()
    temporadas = _temporadas()
    borradores = [f for f in filas if f["estado"] == "borrador"]
    if borradores:
        c1, c2 = st.columns([3, 1])
        c1.info(f"📝 Hay {len(borradores)} en borrador: todavía no salen en el Chat. Revísalas y apruébalas.")
        if c2.button(f"✅ Aprobar las {len(borradores)}", use_container_width=True):
            n = rp.aprobar_borradores()
            st.session_state["resp_aviso"] = f"✅ {n} respuestas aprobadas: ya salen en el Chat."
            st.rerun()

    por_id = {f["id"]: f for f in filas}

    def etiqueta(i):
        if i == 0:
            return "➕ Nueva respuesta"
        f = por_id[i]
        extra = f" · {temporadas.get(f['temporada'], f['temporada'])}" if f["temporada"] else ""
        return f"{'📝' if f['estado'] == 'borrador' else '✅'} {f['categoria']} · {f['titulo']}{extra}"

    elegida = st.selectbox("Respuesta", [0] + list(por_id), format_func=etiqueta, key="resp_elegida",
                           index=1 if por_id else 0)
    f = por_id.get(elegida) or {"titulo": "", "categoria": rp.CATEGORIAS[0], "texto": "", "temporada": "",
                                "estado": "borrador", "usos": 0}
    k = f"resp_{elegida}_{st.session_state.get('resp_version', 0)}"   # al guardar cambia y el formulario se limpia
    c_ed, c_vista = st.columns(2)
    with c_ed:
        titulo = st.text_input("Título", f["titulo"], key=f"{k}_titulo")
        c1, c2 = st.columns(2)
        cats = rp.CATEGORIAS if f["categoria"] in rp.CATEGORIAS else rp.CATEGORIAS + [f["categoria"]]
        categoria = c1.selectbox("Tema", cats, index=cats.index(f["categoria"]), key=f"{k}_cat")
        claves = list(temporadas) if f["temporada"] in temporadas else list(temporadas) + [f["temporada"]]
        temporada = c2.selectbox("Cuándo sale", claves, index=claves.index(f["temporada"]), key=f"{k}_temp",
                                 format_func=lambda x: temporadas.get(x, x))
        texto = st.text_area("Texto", f["texto"], height=320, key=f"{k}_texto")
        with st.expander("Variables disponibles"):
            st.markdown("\n".join(f"- `{{{v}}}`: {d}" for v, d in rp.VARIABLES.items()))
    with c_vista:
        st.markdown("**Así le llegaría hoy al cliente** (ejemplo: Katherine)")
        malas = rp.variables_desconocidas(texto)
        if malas:
            st.error("Estas variables no existen: " + ", ".join("{%s}" % v for v in malas))
        st.code(rp.rellenar(texto, rp.valores("Katherine")) or "(sin texto)", language=None, wrap_lines=True)
        if f["usos"]:
            st.caption(f"Usada {f['usos']} veces desde el Chat.")

    def guardar(estado, aviso):
        try:
            rp.guardar(titulo, categoria, texto, temporada, estado, elegida or None)
        except ValueError as e:
            st.error(str(e))
            return
        st.session_state["resp_aviso"] = aviso
        st.session_state["resp_version"] = st.session_state.get("resp_version", 0) + 1
        st.rerun()

    b1, b2, b3 = st.columns(3)
    if b1.button("✅ Guardar y usar en el Chat", type="primary", use_container_width=True, key=f"{k}_ok"):
        guardar("aprobada", f"✅ «{titulo}» guardada: ya sale en el Chat.")
    if b2.button("📝 Guardar como borrador", use_container_width=True, key=f"{k}_borr"):
        guardar("borrador", f"📝 «{titulo}» guardada como borrador: no sale en el Chat.")
    if elegida:
        with b3.popover("🗑️ Borrar", use_container_width=True):
            st.write(f"¿Borrar «{f['titulo']}»? No se puede recuperar.")
            if st.button("Sí, borrar", key=f"{k}_borrar"):
                rp.borrar(elegida)
                st.session_state["resp_aviso"] = f"«{f['titulo']}» borrada."
                st.rerun()


# ------------------------------------------------------------------------------ Chat
def _enviar(chat, id_resp, destino, sesion, enviar):
    """Callback del botón (corre antes de dibujar el chat, igual que la caja de escritura)."""
    k_texto = f"respchat_txt_{chat}_{id_resp}"
    texto = (st.session_state.get(k_texto) or "").strip()
    faltan = rp.pendientes(texto)
    if not texto or faltan:
        st.session_state[f"respchat_error_{chat}"] = ("Falta completar " + ", ".join(faltan)) if faltan else "El texto está vacío."
        return
    ok = enviar(chat, destino, sesion, texto)       # si falla, el Chat ya guarda el texto y ofrece reintentar
    st.session_state[f"respchat_sel_{chat}"] = None
    st.session_state.pop(k_texto, None)
    if ok:
        try:
            rp.sumar_uso(id_resp)
        except Exception as e:                      # el mensaje ya salió: el contador no debe parecer un fallo
            print(f"[respuestas] no se sumó el uso de {id_resp}: {e}", flush=True)


def boton_chat(chat, destino, sesion, nombre, monto, enviar):
    """Botón «⚡ Respuestas» encima de la caja de escritura. enviar = views.chats._enviar_desde_chat."""
    try:
        _tabla_lista()
        with st.popover("⚡ Respuestas"):
            filas = {f["id"]: f for f in rp.listar(solo_chat=True)}
            if not filas:
                st.caption("Todavía no hay respuestas aprobadas. Se aprueban en Campañas → ⚡ Respuestas.")
                return
            k_sel = f"respchat_sel_{chat}"
            if st.session_state.get(k_sel) not in filas:
                st.session_state[k_sel] = None
            id_resp = st.selectbox("Respuesta", list(filas), key=k_sel, placeholder="Escribe para buscar…",
                                   format_func=lambda i: f"{filas[i]['categoria']} · {filas[i]['titulo']}")
            if id_resp is None:
                return
            k_texto = f"respchat_txt_{chat}_{id_resp}"
            if k_texto not in st.session_state:
                st.session_state[k_texto] = rp.rellenar(filas[id_resp]["texto"], rp.valores(nombre, monto))
            st.text_area("Revisa y corrige antes de enviar", key=k_texto, height=260)
            error = st.session_state.pop(f"respchat_error_{chat}", None)
            if error:
                st.error(error)
            st.button("📤 Enviar al cliente", type="primary", key=f"respchat_env_{chat}", on_click=_enviar,
                      args=(chat, id_resp, destino, sesion, enviar))
    except Exception as e:
        st.caption(f"⚡ Respuestas no disponible: {e}")
