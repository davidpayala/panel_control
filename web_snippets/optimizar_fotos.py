"""Rehace las miniaturas de las fotos de producto (km_card 500px, woocommerce_thumbnail, woocommerce_single)
con calidad 74 desde la foto original, por lotes, usando POST /km/v1/fotos-optimizar (snippet
'KM: fotos de producto livianas'). Reanudable: guarda el avance en respaldos_web/fotos_optimizadas.json.
Uso: python web_snippets/optimizar_fotos.py            (todas las fotos de productos publicados)
     python web_snippets/optimizar_fotos.py 123 456    (solo esos adjuntos)"""
import json, os, sys, time, requests
from dotenv import load_dotenv

RAIZ = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
load_dotenv(os.path.join(RAIZ, '.env'))
W = os.getenv('WOO_URL', 'https://kmlentes.pe').rstrip('/')
REG = os.path.join(RAIZ, 'respaldos_web', 'fotos_optimizadas.json')
s = requests.Session(); s.auth = (os.getenv('WP_USER'), os.getenv('WP_APP_PASSWORD'))


def ids_productos():
    ids, prin, pg = [], set(), 1
    while True:
        js = s.get(f'{W}/wp-json/wc/v3/products', params={'per_page': 100, 'page': pg, 'status': 'publish',
                                                          '_fields': 'id,images'}, timeout=120).json()
        if not js:
            break
        for p in js:
            for i, im in enumerate(p.get('images') or []):
                if im['id'] not in ids:
                    ids.append(im['id'])
                if i == 0:
                    prin.add(im['id'])
        pg += 1
    return [i for i in ids if i in prin] + [i for i in ids if i not in prin]  # primero las de las cuadrículas


def main():
    hecho = json.load(open(REG)) if os.path.exists(REG) else {}
    ids = [int(x) for x in sys.argv[1:]] or ids_productos()
    pend = [i for i in ids if str(i) not in hecho]
    print(f'{len(ids)} fotos, {len(pend)} pendientes', flush=True)
    a = d = 0
    while pend:
        lote, pend = pend[:20], pend[20:]
        try:
            r = s.post(f'{W}/wp-json/km/v1/fotos-optimizar', json={'ids': lote}, timeout=120).json()
        except Exception as e:
            print('error', e, flush=True); pend = lote + pend; time.sleep(30); continue
        for k, v in (r.get('resultado') or {}).items():
            if v == 'pendiente':
                pend.insert(0, int(k)); continue
            hecho[k] = v
            if isinstance(v, dict):
                a += v['antes']; d += v['despues']
        json.dump(hecho, open(REG, 'w'))
        print(f"{len(hecho)} listas, quedan {len(pend)} · lote {r.get('segundos')} s", flush=True)
        time.sleep(2)
    print(f'fin. miniaturas antes {a // 1024} KB → después {d // 1024} KB (incluye el tamaño nuevo de 500 px)')


if __name__ == '__main__':
    main()
