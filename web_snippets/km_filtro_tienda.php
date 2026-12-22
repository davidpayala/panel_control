<?php
// KM: filtro de tienda propio (pedido del usuario, 19-dic-2026), para reemplazar a HUSKY (woocommerce-products-filter).
// Medido antes: con HUSKY cada clic recargaba la página entera (~440 KB, sin caché porque cada combinación es una URL
// nueva): ~1,9 s por clic desde el servidor, 3–5 s en celular, y carga extra para el servidor.
// Cómo funciona ahora:
//  1) Un índice del catálogo (nombre, foto, precio, oferta, stock, marca, categoría, color, contorno, diámetro) se guarda
//     en uploads/km/catalogo-tienda.json (~25 KB comprimido). Se regenera solo un minuto después de cualquier cambio de
//     producto o stock (el panel cambia stock a menudo: se agrupa en una sola reconstrucción) y una vez al día.
//  2) El shortcode [km_filtro_tienda] pinta en el servidor los filtros y los primeros 30 productos (se ven sin esperar
//     a nada y Google los lee), y el navegador filtra con el índice: cada clic responde al instante, sin ir al servidor,
//     con el número de productos al lado de cada opción.
//  3) Los filtros quedan en la dirección (?marca=freshlady&color=verde…), se pueden compartir; esas URL van con noindex.
//     También entiende los enlaces viejos de HUSKY (?swoof=1&product_brand=…).
// REST (solo administradores): GET /wp-json/km/v1/filtro-tienda (estado), POST …/filtro-tienda (reconstruir ya).
// Mantenido desde el repo panel-control (web_snippets/km_filtro_tienda.php).

if ( ! function_exists( 'km_ft_ruta' ) ) {
	function km_ft_ruta() {
		$u = wp_upload_dir( null, false );
		return array( $u['basedir'] . '/km/catalogo-tienda.json', $u['baseurl'] . '/km/catalogo-tienda.json', $u['baseurl'] . '/' );
	}
}

// Páginas donde se usa el filtro (la de prueba y, cuando se apruebe, la tienda).
if ( ! function_exists( 'km_ft_es_pagina' ) ) {
	function km_ft_es_pagina() {
		if ( get_option( 'km_ft_en_tienda' ) && ! is_search() && function_exists( 'is_shop' ) && ( is_shop() || is_product_taxonomy() ) ) {
			return true;
		}
		$p = get_queried_object();
		return $p instanceof WP_Post && has_shortcode( (string) $p->post_content, 'km_filtro_tienda' );
	}
}

if ( ! function_exists( 'km_ft_construir' ) ) {
	function km_ft_construir() {
		$t0 = microtime( true );
		$q  = new WP_Query( array(
			'post_type'              => 'product',
			'post_status'            => 'publish',
			'posts_per_page'         => -1,
			'orderby'                => array( 'menu_order' => 'ASC', 'title' => 'ASC' ), // "Orden predeterminado" de WooCommerce
			'no_found_rows'          => true,
			'update_post_meta_cache' => true,
			'update_post_term_cache' => true,
			'tax_query'              => array( array( 'taxonomy' => 'product_visibility', 'field' => 'name', 'terms' => array( 'exclude-from-catalog' ), 'operator' => 'NOT IN' ) ),
		) );
		list( $archivo, , $up ) = km_ft_ruta();
		$tax   = array( 'b' => 'product_brand', 'c' => 'product_cat', 'co' => 'pa_color', 'ct' => 'pa_contorno', 'd' => 'pa_diametro' );
		$dic   = array(); // clave => slug => array(nombre, orden)
		$prods = array();
		$home  = untrailingslashit( home_url() );
		$img   = function ( $tid, $talla ) use ( $up ) {
			$s = $tid ? wp_get_attachment_image_url( $tid, $talla ) : '';
			return $s ? str_replace( $up, '', $s ) : '';
		};
		foreach ( $q->posts as $post ) {
			$p = wc_get_product( $post );
			if ( ! $p ) {
				continue;
			}
			if ( $p->is_type( 'variable' ) ) {
				$min  = (float) $p->get_variation_price( 'min', true );
				$max  = (float) $p->get_variation_price( 'max', true );
				$rmin = (float) $p->get_variation_regular_price( 'min', true );
				$rmax = (float) $p->get_variation_regular_price( 'max', true );
			} else {
				$min  = $max = (float) wc_get_price_to_display( $p );
				$rmin = $rmax = (float) wc_get_price_to_display( $p, array( 'price' => $p->get_regular_price() ) );
			}
			$tid   = $p->get_image_id();
			$fecha = $p->get_date_created();
			$x     = array(
				'id' => $p->get_id(),
				'n'  => html_entity_decode( wp_strip_all_tags( $p->get_name() ), ENT_QUOTES, 'UTF-8' ),
				'u'  => str_replace( $home, '', get_permalink( $p->get_id() ) ),
				'i'  => $img( $tid, 'medium' ),
				'j'  => $img( $tid, 'woocommerce_single' ),
				'p'  => round( $min, 2 ),
				'pm' => round( $max, 2 ),
				'r'  => round( $rmin, 2 ),
				'rm' => round( $rmax, 2 ),
				'o'  => $p->is_on_sale() ? 1 : 0,
				's'  => $p->is_in_stock() ? 1 : 0,
				// 'a': se puede añadir al carrito desde la tarjeta (simple, comprable y con stock); si no, va a la ficha.
				'a'  => ( $p->is_type( 'simple' ) && $p->is_purchasable() && $p->is_in_stock() ) ? 1 : 0,
				'rs' => function_exists( 'km_tiene_registro_sanitario' ) && km_tiene_registro_sanitario( $p->get_id() ) ? 1 : 0,
				'f'  => $fecha ? (int) floor( $fecha->getTimestamp() / 86400 ) : 0,
				'v'  => (int) $p->get_total_sales(),
			);
			$buscar = array( $x['n'], $p->get_sku() );
			foreach ( $tax as $k => $t ) {
				$terms = get_the_terms( $p->get_id(), $t );
				$slugs = array();
				foreach ( is_array( $terms ) ? $terms : array() as $term ) {
					if ( 'product_cat' === $t ) { // solo la categoría principal (la de arriba del árbol), como mostraba HUSKY
						$anc  = get_ancestors( $term->term_id, 'product_cat', 'taxonomy' );
						$term = $anc ? get_term( end( $anc ), 'product_cat' ) : $term;
						if ( ! $term || is_wp_error( $term ) || 'sin-categoria' === $term->slug || 'uncategorized' === $term->slug ) {
							continue;
						}
					}
					if ( 'b' === $k || 'co' === $k ) {
						$buscar[] = $term->name; // el buscador sigue encontrando la marca real (Fancylook, Eyeshare…)
					}
					if ( 'b' === $k ) { // marcas: solo FreshLady, Meetone y Otros (pedido del usuario, 19-dic)
						$slugs[ in_array( $term->slug, array( 'freshlady', 'meetone' ), true ) ? $term->slug : 'otros' ] = true;
						continue;
					}
					if ( ! isset( $dic[ $k ][ $term->slug ] ) ) {
						$dic[ $k ][ $term->slug ] = array( html_entity_decode( $term->name, ENT_QUOTES, 'UTF-8' ), (int) get_term_meta( $term->term_id, 'order', true ) );
					}
					$slugs[ $term->slug ] = true;
				}
				$x[ $k ] = array_keys( $slugs );
			}
			// Lente sin marca cargada: cuenta como «Otros» (los accesorios sin marca quedan fuera del filtro de marca).
			if ( ! $x['b'] && array_intersect( $x['c'], array( 'lentes-de-contacto-naturales', 'lentes-de-contacto-fantasia' ) ) ) {
				$x['b'] = array( 'otros' );
			}
			$x['k']  = $buscar;
			$prods[] = $x;
		}
		$dic['b'] = array( 'freshlady' => array( 'FreshLady', 0 ), 'meetone' => array( 'Meetone', 1 ), 'otros' => array( 'Otros', 2 ) );
		// Orden inicial: lentes naturales, luego fantasía y al final accesorios (pedido del usuario, 19-dic); dentro de
		// cada grupo, el orden predeterminado de WooCommerce. usort es estable en PHP 8.
		$rango = array( 'lentes-de-contacto-naturales' => 0, 'lentes-de-contacto-fantasia' => 1, 'accesorios-lentes-contacto' => 2 );
		$rk    = function ( $x ) use ( $rango ) {
			$r = 3;
			foreach ( $x['c'] as $c ) {
				$r = isset( $rango[ $c ] ) ? min( $r, $rango[ $c ] ) : $r;
			}
			return $r;
		};
		usort( $prods, function ( $a, $b ) use ( $rk ) { return $rk( $a ) - $rk( $b ); } );
		// Diccionarios ordenados y productos con índices (archivo más chico).
		$f   = array();
		$pos = array();
		foreach ( $tax as $k => $t ) {
			$lista = isset( $dic[ $k ] ) ? $dic[ $k ] : array();
			uksort( $lista, function ( $a, $b ) use ( $lista, $k ) {
				if ( ( 'b' === $k || 'co' === $k || 'ct' === $k ) && $lista[ $a ][1] !== $lista[ $b ][1] ) {
					return $lista[ $a ][1] - $lista[ $b ][1];
				}
				return strnatcasecmp( $lista[ $a ][0], $lista[ $b ][0] );
			} );
			$f[ $k ] = array();
			foreach ( $lista as $slug => $v ) {
				$pos[ $k ][ $slug ] = count( $f[ $k ] );
				$f[ $k ][]          = array( (string) $slug, $v[0] ); // PHP vuelve número las claves numéricas (diámetro «1500»): el JS compara texto
			}
		}
		foreach ( $prods as &$x ) {
			foreach ( $tax as $k => $t ) {
				$x[ $k ] = array_map( function ( $s ) use ( $pos, $k ) { return $pos[ $k ][ $s ]; }, $x[ $k ] );
			}
			$x['k'] = trim( implode( ' ', array_filter( $x['k'] ) ) );
		}
		unset( $x );
		$ver   = time();
		$datos = array( 'ver' => $ver, 'f' => $f, 'p' => $prods );
		wp_mkdir_p( dirname( $archivo ) );
		$json = wp_json_encode( $datos, JSON_UNESCAPED_UNICODE | JSON_UNESCAPED_SLASHES );
		file_put_contents( $archivo . '.tmp', $json );
		rename( $archivo . '.tmp', $archivo );
		update_option( 'km_ft_ver', $ver, true );
		update_option( 'km_ft_estado', array( 'productos' => count( $prods ), 'bytes' => strlen( $json ), 'segundos' => round( microtime( true ) - $t0, 2 ), 'fecha' => wp_date( 'Y-m-d H:i:s' ) ), false );
		// Las páginas con el filtro apuntan a ?v=<versión>: se purgan para que pidan el índice nuevo.
		if ( get_option( 'km_ft_en_tienda' ) && function_exists( 'wc_get_page_id' ) ) {
			do_action( 'litespeed_purge_url', get_permalink( wc_get_page_id( 'shop' ) ) );
		}
		$prueba = get_page_by_path( 'tienda-filtro-prueba' );
		if ( $prueba ) {
			do_action( 'litespeed_purge_url', get_permalink( $prueba ) );
		}
		return $datos;
	}
}

// Reconstrucción: un minuto después del último cambio (agrupa los cambios de stock en ráfaga) y una vez al día.
add_action( 'km_ft_reconstruir', 'km_ft_construir' );
if ( ! function_exists( 'km_ft_programar' ) ) {
	function km_ft_programar() {
		if ( ! wp_next_scheduled( 'km_ft_reconstruir' ) ) {
			wp_schedule_single_event( time() + 60, 'km_ft_reconstruir' );
		}
	}
}
foreach ( array( 'woocommerce_new_product', 'woocommerce_update_product', 'woocommerce_delete_product', 'woocommerce_trash_product', 'woocommerce_update_product_variation', 'woocommerce_product_set_stock', 'woocommerce_variation_set_stock', 'woocommerce_product_set_stock_status', 'woocommerce_variation_set_stock_status' ) as $km_ft_h ) {
	add_action( $km_ft_h, 'km_ft_programar' );
}
add_action( 'set_object_terms', function ( $object_id ) {
	if ( 'product' === get_post_type( $object_id ) ) {
		km_ft_programar();
	}
} );
add_action( 'init', function () {
	if ( ! wp_next_scheduled( 'km_ft_diario' ) ) {
		wp_schedule_event( strtotime( 'tomorrow 04:20' ), 'daily', 'km_ft_diario' );
	}
} );
add_action( 'km_ft_diario', 'km_ft_construir' );

if ( ! function_exists( 'km_ft_datos' ) ) {
	function km_ft_datos() {
		static $d = null;
		if ( null === $d ) {
			list( $archivo ) = km_ft_ruta();
			$d = is_readable( $archivo ) ? json_decode( file_get_contents( $archivo ), true ) : null;
			if ( ! $d ) {
				$d = km_ft_construir();
			}
		}
		return $d;
	}
}

if ( ! function_exists( 'km_ft_colores' ) ) {
	function km_ft_colores() {
		return array(
			'azul-celeste'         => '#3f9ad6',
			'gris-blanco'          => '#c9cfd4',
			'marron-chocolate'     => '#7a4a2b',
			'miel-amarillo-dorado' => '#d6a23e',
			'mix'                  => 'conic-gradient(#e0562b,#d6a23e,#3f9b58,#3f9ad6,#b45fb0,#e0562b)',
			'n'                    => '#1f1f1f',
			'rojo-naranja'         => '#e0562b',
			'rosado-morado'        => '#b45fb0',
			'verde'                => '#3f9b58',
		);
	}
}

if ( ! function_exists( 'km_ft_precio' ) ) {
	function km_ft_precio( $x ) {
		$s = function ( $v ) { return 'S/&nbsp;' . number_format( (float) $v, 2, '.', ',' ); };
		$a = $x['p'] < $x['pm'] ? $s( $x['p'] ) . ' – ' . $s( $x['pm'] ) : $s( $x['p'] );
		if ( $x['o'] && $x['r'] > $x['p'] && $x['p'] == $x['pm'] ) {
			$a = '<del>' . $s( $x['r'] ) . '</del> <ins>' . $s( $x['p'] ) . '</ins>';
		}
		return $a . ' <small class="woocommerce-price-suffix">inc. IGV</small>';
	}
}

// Tarjeta de producto: el mismo HTML que arma el JS (fn tarjeta). Usa las clases de las tarjetas de WooCommerce para
// heredar el estilo de 'KM: diseño y confianza' y del tema de temporada.
if ( ! function_exists( 'km_ft_tarjeta' ) ) {
	function km_ft_tarjeta( $x, $up, $n ) {
		$u   = esc_url( home_url( $x['u'] ) );
		$alt = esc_attr( $x['n'] );
		$img = $x['i'] ? '<img src="' . esc_url( $up . $x['i'] ) . '"' . ( $x['j'] ? ' srcset="' . esc_url( $up . $x['i'] ) . ' 300w, ' . esc_url( $up . $x['j'] ) . ' 600w" sizes="(max-width: 781px) 47vw, 280px"' : '' ) . ' width="300" height="300" alt="' . $alt . '"' . ( $n < 3 ? ' fetchpriority="high"' : ' loading="lazy"' ) . ' decoding="async">' : '';
		$sel = ( $x['o'] ? '<span class="km-ft-oferta">Oferta</span>' : '' ) . ( $x['s'] ? '' : '<span class="km-ft-agotado">Agotado</span>' ) . ( $x['rs'] ? '<span class="km-rs-sello" title="Producto con registro sanitario">Registro sanitario</span>' : '' );
		$btn = $x['a'] ? '<a class="wp-block-button__link wp-element-button" href="' . $u . '" data-add="' . (int) $x['id'] . '">Añadir al carrito</a>' : '<a class="wp-block-button__link wp-element-button" href="' . $u . '">' . ( $x['s'] ? 'Ver opciones' : 'Ver producto' ) . '</a>';
		return '<li class="wc-block-product km-ft-item"><div class="wc-block-components-product-image km-ft-img"><a href="' . $u . '">' . $img . '</a>' . $sel . '</div>'
			. '<h3 class="wp-block-post-title has-text-align-center"><a href="' . $u . '">' . esc_html( $x['n'] ) . '</a></h3>'
			. '<div class="wc-block-components-product-price has-text-align-center">' . km_ft_precio( $x ) . '</div>'
			. '<div class="wp-block-button wc-block-components-product-button wp-block-woocommerce-product-button">' . $btn . '</div></li>';
	}
}

add_shortcode( 'km_filtro_tienda', function ( $atts = array() ) {
	return km_ft_html( isset( $atts['ids'] ) ? array_filter( array_map( 'intval', explode( ',', $atts['ids'] ) ) ) : null );
} );

// $ids: limitar el filtro a estos productos (archivo de categoría, marca o etiqueta); null = todo el catálogo.
function km_ft_html( $ids = null ) {
	$d = km_ft_datos();
	if ( ! $d || empty( $d['p'] ) ) {
		return '';
	}
	if ( null !== $ids ) {
		$base   = array_flip( $ids );
		$d['p'] = array_values( array_filter( $d['p'], function ( $x ) use ( $base ) { return isset( $base[ $x['id'] ] ); } ) );
	}
	list( , $url, $up ) = km_ft_ruta();
	$f      = $d['f'];
	$titulo = array( 'c' => 'Categoría', 'b' => 'Marca', 'co' => 'Color del lente', 'ct' => 'Contorno', 'd' => 'Diámetro' );
	$cuenta = array();
	$oferta = 0;
	$stock  = 0;
	foreach ( $d['p'] as $x ) {
		foreach ( $titulo as $k => $t ) {
			foreach ( $x[ $k ] as $i ) {
				$cuenta[ $k ][ $i ] = ( isset( $cuenta[ $k ][ $i ] ) ? $cuenta[ $k ][ $i ] : 0 ) + 1;
			}
		}
		$oferta += $x['o'];
		$stock  += $x['s'];
	}
	$col = km_ft_colores();
	$GLOBALS['km_ft_usado'] = true;
	ob_start();
	?>
<div class="km-ft" id="km-ft" data-src="<?php echo esc_url( add_query_arg( 'v', $d['ver'], $url ) ); ?>" data-up="<?php echo esc_url( $up ); ?>" data-home="<?php echo esc_url( untrailingslashit( home_url() ) ); ?>"<?php echo null !== $ids ? ' data-ids="' . esc_attr( implode( ',', wp_list_pluck( $d['p'], 'id' ) ) ) . '"' : ''; ?>>
<div class="km-ft-barra">
	<button type="button" class="km-ft-abrir" aria-controls="km-ft-panel" aria-expanded="false"><svg width="18" height="18" viewBox="0 0 24 24" aria-hidden="true"><path fill="currentColor" d="M3 5h18v2H3zm4 6h10v2H7zm3 6h4v2h-4z"/></svg> Filtrar <span class="km-ft-badge" hidden></span></button>
	<p class="km-ft-total" aria-live="polite"><strong><?php echo count( $d['p'] ); ?></strong> productos</p>
	<label class="km-ft-orden"><span class="screen-reader-text">Ordenar por</span><select data-orden>
		<option value="rec">Recomendados</option><option value="nuevo">Más nuevos</option><option value="precio">Precio: menor a mayor</option><option value="precio-desc">Precio: mayor a menor</option>
	</select></label>
</div>
<div class="km-ft-cuerpo">
<aside class="km-ft-panel" id="km-ft-panel" aria-label="Filtros">
	<div class="km-ft-cab"><strong>Filtros</strong><button type="button" class="km-ft-cerrar" aria-label="Cerrar filtros">×</button></div>
	<div class="km-ft-scroll">
	<div class="km-ft-buscar"><input type="search" data-q placeholder="Buscar por nombre o código" aria-label="Buscar en la tienda" autocomplete="off"></div>
	<label class="km-ft-switch"><input type="checkbox" data-flag="oferta"><span class="km-ft-sw" aria-hidden="true"></span>En oferta <span class="km-ft-n" data-n="oferta"><?php echo (int) $oferta; ?></span></label>
	<label class="km-ft-switch"><input type="checkbox" data-flag="stock"><span class="km-ft-sw" aria-hidden="true"></span>Solo disponibles <span class="km-ft-n" data-n="stock"><?php echo (int) $stock; ?></span></label>
	<?php foreach ( $titulo as $k => $t ) : if ( empty( $f[ $k ] ) || ( null !== $ids && count( isset( $cuenta[ $k ] ) ? $cuenta[ $k ] : array() ) < 2 ) ) { continue; } $chip = ( 'co' === $k || 'd' === $k ); ?>
	<details class="km-ft-grupo km-ft-g-<?php echo esc_attr( $k ); ?>" open>
		<summary><?php echo esc_html( $t ); ?></summary>
		<div class="km-ft-ops<?php echo $chip ? ' km-ft-chips' : ''; ?>">
		<?php foreach ( $f[ $k ] as $i => $o ) : $c = isset( $cuenta[ $k ][ $i ] ) ? $cuenta[ $k ][ $i ] : 0; ?>
			<label class="km-ft-op"><input type="checkbox" data-k="<?php echo esc_attr( $k ); ?>" value="<?php echo esc_attr( $o[0] ); ?>"><?php
			if ( 'co' === $k ) {
				echo '<span class="km-ft-dot" style="background:' . esc_attr( isset( $col[ $o[0] ] ) ? $col[ $o[0] ] : '#ccc' ) . '"></span>';
			}
			?><span class="km-ft-lbl"><?php echo esc_html( str_replace( ' – ', ' / ', $o[1] ) ); ?></span> <span class="km-ft-n" data-n="<?php echo esc_attr( $k . ':' . $i ); ?>"><?php echo (int) $c; ?></span></label>
		<?php endforeach; ?>
		</div>
	</details>
	<?php endforeach; ?>
	</div>
	<div class="km-ft-pie"><button type="button" class="km-ft-limpiar">Limpiar</button><button type="button" class="km-ft-ver wp-element-button">Ver <span data-total><?php echo count( $d['p'] ); ?></span> productos</button></div>
</aside>
<div class="km-ft-fondo" hidden></div>
<div class="km-ft-res">
	<div class="km-ft-activos" hidden></div>
	<ul class="wc-block-product-template km-ft-grid">
	<?php foreach ( array_slice( $d['p'], 0, 30 ) as $n => $x ) { echo km_ft_tarjeta( $x, $up, $n ); } ?>
	</ul>
	<p class="km-ft-vacio" hidden>No hay productos con estos filtros. <button type="button" class="km-ft-limpiar">Quitar filtros</button></p>
	<div class="km-ft-mas-w"><button type="button" class="km-ft-mas wp-element-button"<?php echo count( $d['p'] ) > 30 ? '' : ' hidden'; ?>>Ver más productos</button></div>
</div>
</div>
</div>


	<?php
	return ob_get_clean();
}

// CSS y JS fuera del contenido: WordPress pasa el contenido por wptexturize (cambiaba && por &#038;&#038; y rompía el JS).
add_action( 'wp_head', function () {
	if ( km_ft_es_pagina() ) {
		?>
<style id="km-ft-css">
.km-ft{--g:var(--km-p,#096385);margin:0 0 48px}
.km-ft-pagina{max-width:var(--wp--style--global--wide-size,1280px);margin:0 auto;padding:24px clamp(16px,4vw,32px) 0;box-sizing:border-box}
.km-ft-pagina .wp-block-query-title{margin:8px 0 20px;color:var(--km-dark,#0d2b45)}
.km-ft-desc{color:var(--km-muted,#5f6d78);margin:-8px 0 20px;max-width:900px}
.km-ft-barra{display:flex;align-items:center;gap:12px;margin:0 0 18px;flex-wrap:wrap}
.km-ft-total{margin:0!important;color:var(--km-muted,#5f6d78);font-size:15px}.km-ft-total strong{color:var(--km-dark,#0d2b45)}
.km-ft-orden{margin-left:auto}.km-ft-orden select{border:1px solid var(--km-line,#e2e9ee);border-radius:999px;padding:8px 32px 8px 14px;background:#fff;font:inherit;font-size:14px;color:var(--km-text,#2f3b45);cursor:pointer}
.km-ft-abrir{display:none;align-items:center;gap:6px;border:1px solid var(--km-line,#e2e9ee);background:#fff;border-radius:999px;padding:8px 16px;font:inherit;font-size:14px;font-weight:600;color:var(--km-dark,#0d2b45);cursor:pointer}
.km-ft-badge{background:var(--g);color:#fff;border-radius:999px;font-size:11px;min-width:18px;padding:1px 6px;text-align:center}
.km-ft-cuerpo{display:grid;grid-template-columns:260px 1fr;gap:32px;align-items:start}
.km-ft-panel{position:sticky;top:calc(var(--km-head,96px) + 12px);max-height:calc(100vh - var(--km-head,96px) - 24px);display:flex;flex-direction:column}
.km-ft-scroll{overflow:auto;overscroll-behavior:contain;padding-right:6px;scrollbar-width:thin}
.km-ft-cab,.km-ft-pie{display:none}
.km-ft-buscar input{width:100%;box-sizing:border-box;border:1px solid var(--km-line,#e2e9ee);border-radius:999px;padding:10px 16px;font:inherit;font-size:14px;background:var(--km-soft,#f2f7f9)}
.km-ft-buscar{margin:0 0 14px}
.km-ft-switch{display:flex;align-items:center;gap:10px;margin:0 0 10px;cursor:pointer;font-size:15px;color:var(--km-dark,#0d2b45)}
.km-ft-switch input,.km-ft-op input{position:absolute;opacity:0;width:1px;height:1px;pointer-events:none}
.km-ft-sw{width:36px;height:20px;border-radius:999px;background:#cfd8de;position:relative;transition:background .2s;flex:none}
.km-ft-sw:after{content:"";position:absolute;top:2px;left:2px;width:16px;height:16px;border-radius:50%;background:#fff;box-shadow:0 1px 3px rgba(0,0,0,.25);transition:transform .2s}
.km-ft-switch input:checked+.km-ft-sw{background:var(--g)}.km-ft-switch input:checked+.km-ft-sw:after{transform:translateX(16px)}
.km-ft-switch input:focus-visible+.km-ft-sw,.km-ft-op input:focus-visible~.km-ft-lbl{outline:2px solid var(--g);outline-offset:2px}
.km-ft-grupo{border-top:1px solid var(--km-line,#e2e9ee);padding:12px 0}
.km-ft-grupo summary{cursor:pointer;font-weight:700;color:var(--km-dark,#0d2b45);font-size:15px;list-style:none;display:flex;justify-content:space-between;align-items:center}
.km-ft-grupo summary::-webkit-details-marker{display:none}
.km-ft-grupo summary:after{content:"";width:8px;height:8px;border-right:2px solid currentColor;border-bottom:2px solid currentColor;transform:rotate(45deg);margin-right:4px;transition:transform .2s}
.km-ft-grupo[open] summary:after{transform:rotate(-135deg)}
.km-ft-ops{margin-top:10px;display:flex;flex-direction:column;gap:2px}
.km-ft-op{display:flex;align-items:center;gap:8px;cursor:pointer;padding:5px 4px;border-radius:8px;font-size:14px;color:var(--km-text,#2f3b45);line-height:1.3}
.km-ft-op:hover{background:var(--km-soft,#f2f7f9)}
.km-ft-ops:not(.km-ft-chips) .km-ft-op:before{content:"";width:18px;height:18px;border:1.5px solid #b7c3cc;border-radius:5px;flex:none;background:#fff center/12px no-repeat;transition:background-color .15s,border-color .15s}
.km-ft-ops:not(.km-ft-chips) .km-ft-op:has(input:checked):before{background-color:var(--g);border-color:var(--g);background-image:url("data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 12 12'%3E%3Cpath d='M2 6.5l2.5 2.5L10 3.5' fill='none' stroke='%23fff' stroke-width='2'/%3E%3C/svg%3E")}
.km-ft-n{margin-left:auto;font-size:12px;color:var(--km-muted,#5f6d78);background:var(--km-soft,#f2f7f9);border-radius:999px;padding:1px 8px;min-width:14px;text-align:center}
.km-ft-switch .km-ft-n{margin-left:auto}
.km-ft-chips{flex-direction:row;flex-wrap:wrap;gap:6px}
.km-ft-chips .km-ft-op{border:1px solid var(--km-line,#e2e9ee);border-radius:999px;padding:6px 10px;background:#fff;font-size:13px}
.km-ft-chips .km-ft-op .km-ft-n{margin-left:2px;background:none;padding:0;min-width:0}
.km-ft-chips .km-ft-op:has(input:checked){border-color:var(--g);background:var(--g);color:#fff}
.km-ft-chips .km-ft-op:has(input:checked) .km-ft-n{color:rgba(255,255,255,.85)}
.km-ft-g-co .km-ft-chips{flex-direction:column;gap:2px}.km-ft-g-co .km-ft-chips .km-ft-op{border:0;border-radius:8px;padding:5px 4px;font-size:14px}
.km-ft-g-co .km-ft-chips .km-ft-op .km-ft-n{margin-left:auto;background:var(--km-soft,#f2f7f9);padding:1px 8px}
.km-ft-g-co .km-ft-chips .km-ft-op:has(input:checked){background:var(--km-soft,#f2f7f9);color:var(--km-dark,#0d2b45);font-weight:700}
.km-ft-g-co .km-ft-chips .km-ft-op:has(input:checked) .km-ft-n{color:var(--km-muted,#5f6d78)}
.km-ft-dot{width:18px;height:18px;border-radius:50%;flex:none;box-shadow:inset 0 0 0 1px rgba(0,0,0,.15)}
.km-ft-op:has(input:checked) .km-ft-dot{box-shadow:0 0 0 2px #fff,0 0 0 4px var(--g)}
.km-ft-op.km-ft-cero{opacity:.4;cursor:default}.km-ft-op.km-ft-cero:hover{background:none}
.km-ft-activos{display:flex;flex-wrap:wrap;gap:8px;margin:0 0 16px}
.km-ft-activos button{border:1px solid var(--g);color:var(--g);background:#fff;border-radius:999px;padding:5px 12px;font:inherit;font-size:13px;cursor:pointer}
.km-ft-activos button:after{content:" ×";font-weight:700}
.km-ft-activos .km-ft-limpiar{border-color:transparent;text-decoration:underline}.km-ft-activos .km-ft-limpiar:after{content:""}
ul.km-ft-grid{display:grid!important;grid-template-columns:repeat(3,minmax(0,1fr))!important;gap:20px!important;list-style:none;margin:0!important;padding:0!important}
ul.km-ft-grid>li.km-ft-item{width:auto!important;max-width:none!important;margin:0!important;text-align:center}
.km-ft-img{position:relative;overflow:hidden;aspect-ratio:1/1;background:var(--km-soft,#f2f7f9)}
.km-ft-img img{width:100%;height:100%;display:block;object-fit:cover}
.km-ft-item .wp-block-post-title{margin:0 0 8px!important}
.km-ft-item .wc-block-components-product-price{margin:0 0 14px}
.km-ft-item .wp-block-button{margin-top:auto!important;display:flex;justify-content:center}
.km-ft-item .wp-block-button__link{font-size:14px;padding:9px 18px}
.km-ft-oferta,.km-ft-agotado{position:absolute;top:8px;left:8px;z-index:2;border-radius:999px;padding:3px 10px;font-size:12px;font-weight:700;pointer-events:none}
.km-ft-oferta{background:#c2410c;color:#fff}.km-ft-agotado{background:rgba(13,43,69,.85);color:#fff;left:auto;right:8px}
.km-ft-vacio{text-align:center;padding:48px 16px;color:var(--km-muted,#5f6d78)}
.km-ft-vacio button{background:none;border:0;color:var(--g);text-decoration:underline;font:inherit;cursor:pointer}
.km-ft-mas-w{text-align:center;margin-top:28px}.km-ft-mas{background:var(--g)!important;color:#fff!important;border:0;border-radius:999px;padding:12px 28px!important;font-size:15px!important;cursor:pointer}
.km-ft-cargando ul.km-ft-grid{opacity:.6}
@media(max-width:1100px){ul.km-ft-grid{grid-template-columns:repeat(2,minmax(0,1fr))!important}}
@media(max-width:899px){
 .km-ft-cuerpo{display:block}
 .km-ft-abrir{display:inline-flex}
 .km-ft-barra{position:sticky;top:0;z-index:30;background:#fff;padding:10px 0;margin:0 0 12px;border-bottom:1px solid var(--km-line,#e2e9ee);flex-wrap:nowrap;gap:8px}
 .km-ft-abrir{padding:8px 12px;flex:none}
 .km-ft-total{white-space:nowrap}
 .km-ft-orden{min-width:0;flex:0 1 auto}
 .km-ft-total{font-size:13px}
 .km-ft-orden select{padding:8px 24px 8px 10px;font-size:13px;max-width:40vw;width:100%}
 .km-ft-panel{position:fixed;inset:0 auto 0 0;top:0;width:min(88vw,360px);max-height:none;height:100%;background:#fff;z-index:100000;transform:translateX(-105%);transition:transform .25s ease;box-shadow:0 0 40px rgba(0,0,0,.2)}
 .km-ft-open .km-ft-panel{transform:none}
 .km-ft-cab{display:flex;justify-content:space-between;align-items:center;padding:14px 16px;border-bottom:1px solid var(--km-line,#e2e9ee);font-size:17px;color:var(--km-dark,#0d2b45)}
 .km-ft-cerrar{border:0;background:none;font-size:30px;line-height:1;cursor:pointer;color:var(--km-dark,#0d2b45);padding:0 4px}
 .km-ft-scroll{flex:1;padding:14px 16px}
 .km-ft-pie{display:flex;gap:10px;padding:12px 16px;border-top:1px solid var(--km-line,#e2e9ee)}
 .km-ft-pie .km-ft-limpiar{flex:none;border:1px solid var(--km-line,#e2e9ee);background:#fff;border-radius:999px;padding:10px 16px;font:inherit;cursor:pointer}
 .km-ft-pie .km-ft-ver{flex:1;padding:12px!important;font-size:15px!important;background:var(--g)!important;color:#fff!important;border:0;border-radius:999px}
 .km-ft-fondo{position:fixed;inset:0;background:rgba(13,43,69,.45);z-index:99999}
 .km-ft-op{padding:8px 4px}
 ul.km-ft-grid{gap:12px!important}
 .km-ft-item .wp-block-post-title{font-size:13px!important;padding:0 8px}
 .km-ft-item .wp-block-button__link{font-size:12px!important;padding:8px 12px!important}
}
</style>
		<?php
	}
}, 20 );
add_action( 'wp_footer', function () {
	if ( empty( $GLOBALS['km_ft_usado'] ) ) {
		return;
	}
	?>
<script id="km-ft-js">
(function(){
var R=document.getElementById('km-ft');if(!R||R.dataset.ok)return;R.dataset.ok=1;
var UP=R.dataset.up,HOME=R.dataset.home,PASO=30,mostrar=PASO,D=null;
var KS=['c','b','co','ct','d'],UK={b:'marca',c:'categoria',co:'color',ct:'contorno',d:'diametro'},LEG={b:'product_brand',c:'product_cat',co:'pa_color',ct:'pa_contorno',d:'pa_diametro'};
var st={oferta:false,stock:false,q:'',orden:'rec'};KS.forEach(function(k){st[k]=new Set()});
var $=function(s,el){return (el||R).querySelector(s)},$$=function(s,el){return Array.prototype.slice.call((el||R).querySelectorAll(s))};
var grid=$('.km-ft-grid');
function norm(s){return String(s||'').toLowerCase().normalize('NFD').replace(/[\u0300-\u036f]/g,'')}
function esc(s){return String(s).replace(/[&<>"]/g,function(c){return {'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]})}
function sol(v){return 'S/&nbsp;'+Number(v).toFixed(2).replace(/\B(?=(\d{3})+(?!\d))/g,',')}
function precio(x){var a=x.p<x.pm?sol(x.p)+' – '+sol(x.pm):sol(x.p);if(x.o&&x.r>x.p&&x.p==x.pm)a='<del>'+sol(x.r)+'</del> <ins>'+sol(x.p)+'</ins>';return a+' <small class="woocommerce-price-suffix">inc. IGV</small>'}
function tarjeta(x,n){var u=esc(HOME+x.u),alt=esc(x.n);
 var img=x.i?'<img src="'+esc(UP+x.i)+'"'+(x.j?' srcset="'+esc(UP+x.i)+' 300w, '+esc(UP+x.j)+' 600w" sizes="(max-width: 781px) 47vw, 280px"':'')+' width="300" height="300" alt="'+alt+'"'+(n<3?'':' loading="lazy"')+' decoding="async">':'';
 var sel=(x.o?'<span class="km-ft-oferta">Oferta</span>':'')+(x.s?'':'<span class="km-ft-agotado">Agotado</span>')+(x.rs?'<span class="km-rs-sello" title="Producto con registro sanitario">Registro sanitario</span>':'');
 var btn=x.a?'<a class="wp-block-button__link wp-element-button" href="'+u+'" data-add="'+x.id+'">Añadir al carrito</a>':'<a class="wp-block-button__link wp-element-button" href="'+u+'">'+(x.s?'Ver opciones':'Ver producto')+'</a>';
 return '<li class="wc-block-product km-ft-item"><div class="wc-block-components-product-image km-ft-img"><a href="'+u+'">'+img+'</a>'+sel+'</div><h3 class="wp-block-post-title has-text-align-center"><a href="'+u+'">'+esc(x.n)+'</a></h3><div class="wc-block-components-product-price has-text-align-center">'+precio(x)+'</div><div class="wp-block-button wc-block-components-product-button wp-block-woocommerce-product-button">'+btn+'</div></li>'}
function leerURL(){var P=new URLSearchParams(location.search);
 KS.forEach(function(k){var v=P.get(UK[k])||P.get(LEG[k])||'';var a=v?v.split(',').filter(Boolean):[];if(k==='b')a=a.map(function(s){return s==='freshlady'||s==='meetone'?s:'otros'});st[k]=new Set(a)});
 st.oferta=P.get('oferta')==='1'||P.get('onsales')==='salesonly';st.stock=P.get('stock')==='1';st.q=P.get('q')||'';st.orden=P.get('orden')||'rec';
 $$('input[data-k]').forEach(function(i){i.checked=st[i.dataset.k].has(i.value)});
 $$('input[data-flag]').forEach(function(i){i.checked=st[i.dataset.flag]});$('[data-q]').value=st.q;$('[data-orden]').value=st.orden;}
function escribirURL(){var P=new URLSearchParams(location.search);
 ['swoof','onsales','paged'].concat(KS.map(function(k){return LEG[k]})).forEach(function(k){P.delete(k)});
 KS.forEach(function(k){st[k].size?P.set(UK[k],Array.from(st[k]).join(',')):P.delete(UK[k])});
 st.oferta?P.set('oferta','1'):P.delete('oferta');st.stock?P.set('stock','1'):P.delete('stock');
 st.q?P.set('q',st.q):P.delete('q');st.orden!=='rec'?P.set('orden',st.orden):P.delete('orden');
 var s=P.toString().replace(/%2C/g,',');history.replaceState(history.state,'',location.pathname+(s?'?'+s:'')+location.hash);}
function cumple(x,sin,qt){
 if(st.oferta&&sin!=='oferta'&&!x.o)return false;if(st.stock&&sin!=='stock'&&!x.s)return false;
 for(var i=0;i<KS.length;i++){var k=KS[i];if(k===sin||!st[k].size)continue;var ok=false,a=x[k];for(var j=0;j<a.length;j++){if(st[k].has(D.f[k][a[j]][0])){ok=true;break}}if(!ok)return false}
 for(var t=0;t<qt.length;t++)if(x._k.indexOf(qt[t])<0)return false;return true}
function nFiltros(){var n=(st.oferta?1:0)+(st.stock?1:0)+(st.q?1:0);KS.forEach(function(k){n+=st[k].size});return n}
function pintar(desplazar){if(!D)return;var qt=norm(st.q).split(/\s+/).filter(Boolean);
 var res=D.p.filter(function(x){return cumple(x,null,qt)});
 var o=st.orden;if(o!=='rec')res=res.slice().sort(function(a,b){return o==='precio'?a.p-b.p||a._o-b._o:o==='precio-desc'?b.p-a.p||a._o-b._o:o==='nuevo'?b.f-a.f||a._o-b._o:b.v-a.v||a._o-b._o});
 // cuántos productos quedarían al marcar cada opción (respetando los demás filtros)
 KS.forEach(function(k){var c={};D.p.forEach(function(x){if(cumple(x,k,qt))x[k].forEach(function(i){c[i]=(c[i]||0)+1})});
  $$('[data-n^="'+k+':"]').forEach(function(el){var i=el.dataset.n.split(':')[1],v=c[i]||0;el.textContent=v;var l=el.closest('.km-ft-op'),inp=l.querySelector('input'),chk=inp.checked;l.classList.toggle('km-ft-cero',!v&&!chk);inp.disabled=!v&&!chk})});
 ['oferta','stock'].forEach(function(f){var v=0;D.p.forEach(function(x){if(cumple(x,f,qt)&&x[f==='oferta'?'o':'s'])v++});$('[data-n="'+f+'"]').textContent=v});
 $('.km-ft-total').innerHTML='<strong>'+res.length+'</strong> '+(res.length===1?'producto':'productos');$('[data-total]').textContent=res.length;
 var nf=nFiltros(),b=$('.km-ft-badge');b.hidden=!nf;b.textContent=nf;
 var ac=[];KS.forEach(function(k){st[k].forEach(function(s){var t=D.f[k].filter(function(z){return z[0]===s})[0];if(t)ac.push('<button type="button" data-quitar="'+k+':'+esc(s)+'">'+esc(t[1].replace(' – ',' / '))+'</button>')})});
 if(st.oferta)ac.push('<button type="button" data-quitar="oferta">En oferta</button>');if(st.stock)ac.push('<button type="button" data-quitar="stock">Solo disponibles</button>');
 if(st.q)ac.push('<button type="button" data-quitar="q">“'+esc(st.q)+'”</button>');if(ac.length>1)ac.push('<button type="button" class="km-ft-limpiar">Limpiar todo</button>');
 var A=$('.km-ft-activos');A.innerHTML=ac.join('');A.hidden=!ac.length;
 grid.innerHTML=res.slice(0,mostrar).map(tarjeta).join('');$('.km-ft-vacio').hidden=!!res.length;$('.km-ft-mas').hidden=res.length<=mostrar;
 escribirURL();
 if(desplazar&&!R.classList.contains('km-ft-open')){var y=R.getBoundingClientRect().top;if(y<0)window.scrollTo({top:window.scrollY+y-110,behavior:'smooth'})}}
function cambio(e){var i=e.target;
 if(i.dataset.k){i.checked?st[i.dataset.k].add(i.value):st[i.dataset.k].delete(i.value)}
 else if(i.dataset.flag){st[i.dataset.flag]=i.checked}else if(i.hasAttribute('data-orden')){st.orden=i.value}else return;
 mostrar=PASO;pintar(true)}
R.addEventListener('change',cambio);
var tq;R.addEventListener('input',function(e){if(!e.target.hasAttribute('data-q'))return;clearTimeout(tq);tq=setTimeout(function(){st.q=e.target.value.trim();mostrar=PASO;pintar(false)},150)});
function limpiar(){KS.forEach(function(k){st[k].clear()});st.oferta=st.stock=false;st.q='';$$('input[data-k],input[data-flag]').forEach(function(i){i.checked=false});$('[data-q]').value='';mostrar=PASO;pintar(true)}
function abrir(v){R.classList.toggle('km-ft-open',v);$('.km-ft-fondo').hidden=!v;$('.km-ft-abrir').setAttribute('aria-expanded',v);document.documentElement.style.overflow=v?'hidden':''}
R.addEventListener('click',function(e){var t=e.target.closest('button,a[data-add]');if(!t)return;
 if(t.classList.contains('km-ft-limpiar')){limpiar();return}
 if(t.classList.contains('km-ft-abrir')){abrir(true);return}
 if(t.classList.contains('km-ft-cerrar')){abrir(false);return}
 if(t.classList.contains('km-ft-ver')){abrir(false);var y=R.getBoundingClientRect().top;if(y<0)window.scrollTo({top:window.scrollY+y-10});return}
 if(t.classList.contains('km-ft-mas')){mostrar+=PASO;pintar(false);return}
 if(t.dataset.quitar){var q=t.dataset.quitar,k=q.split(':')[0],s=q.slice(k.length+1);
  if(q==='oferta'||q==='stock'){st[q]=false;$('input[data-flag="'+q+'"]').checked=false}else if(q==='q'){st.q='';$('[data-q]').value=''}
  else{st[k].delete(s);$$('input[data-k="'+k+'"]').forEach(function(i){if(i.value===s)i.checked=false})}mostrar=PASO;pintar(true);return}
 if(t.dataset.add){e.preventDefault();if(t.dataset.busy)return;t.dataset.busy=1;var txt=t.textContent;t.textContent='Añadiendo…';
  var fd=new FormData();fd.append('product_id',t.dataset.add);fd.append('quantity','1');
  fetch(HOME+'/?wc-ajax=add_to_cart',{method:'POST',body:fd,credentials:'same-origin'}).then(function(r){return r.json()}).then(function(j){
   if(!j||j.error){location.href=t.href;return}
   t.textContent='✓ Agregado';setTimeout(function(){t.textContent=txt;delete t.dataset.busy},2500);
   try{if(window.jQuery)jQuery(document.body).trigger('added_to_cart',[j.fragments,j.cart_hash,jQuery(t)])}catch(x){}
   document.body.dispatchEvent(new CustomEvent('wc-blocks_added_to_cart',{bubbles:true,cancelable:true}));
  }).catch(function(){location.href=t.href})}});
$('.km-ft-fondo').addEventListener('click',function(){abrir(false)});
document.addEventListener('keydown',function(e){if(e.key==='Escape'&&R.classList.contains('km-ft-open'))abrir(false)});
// alto de la cabecera fija (PC) para que el panel de filtros quede pegado debajo
function cab(){var h=document.querySelector('header.site-header');var v=h&&getComputedStyle(h).position==='sticky'?h.getBoundingClientRect().bottom:0;R.style.setProperty('--km-head',Math.max(0,Math.round(v))+'px')}
cab();addEventListener('resize',cab,{passive:true});
leerURL();var conFiltro=nFiltros()||st.orden!=='rec';if(conFiltro)R.classList.add('km-ft-cargando');
fetch(R.dataset.src).then(function(r){return r.json()}).then(function(d){D=d;KS.forEach(function(k){D.f[k].forEach(function(z){z[0]=String(z[0])})});if(R.dataset.ids){var B=new Set(R.dataset.ids.split(',').map(Number));D.p=D.p.filter(function(x){return B.has(x.id)})}D.p.forEach(function(x,i){x._o=i;x._k=norm(x.k)});R.classList.remove('km-ft-cargando');
 // Enlaces viejos con valores que ya no existen (p. ej. categoría «natural»): se pasan al valor que lo contiene
 // («lentes-de-contacto-naturales») o se descartan, para no mostrar una tienda vacía.
 KS.forEach(function(k){var ok=D.f[k].map(function(z){return z[0]}),nv=new Set();st[k].forEach(function(v){if(ok.indexOf(v)>=0)nv.add(v);else{var m=ok.filter(function(z){return z.indexOf(v)>=0})[0];if(m)nv.add(m)}});st[k]=nv});
 $$('input[data-k]').forEach(function(i){i.checked=st[i.dataset.k].has(i.value)});
 pintar(false)}).catch(function(){R.classList.remove('km-ft-cargando')});
})();
</script>
	<?php
}, 30 );

// Tienda y archivos de producto (categoría, marca, etiqueta): con la opción km_ft_en_tienda activa, la plantilla
// archive-product no pinta su columna HUSKY + lista de WooCommerce (contenedor Spectra 59c0ef06) y en su lugar va el
// filtro propio, limitado a los productos del archivo. pre_render_block evita incluso armar la consulta de WooCommerce.
// La plantilla no se editó: para volver atrás basta con apagar la opción (POST km/v1/filtro-tienda en_tienda=0).
add_filter( 'pre_render_block', function ( $pre, $bloque ) {
	if ( null !== $pre || 'uagb/container' !== $bloque['blockName'] || ! isset( $bloque['attrs']['block_id'] ) || '59c0ef06' !== $bloque['attrs']['block_id'] || ! km_ft_es_pagina() ) {
		return $pre;
	}
	$ids = null;
	if ( is_product_taxonomy() ) {
		$t   = get_queried_object();
		$ids = get_posts( array(
			'post_type'      => 'product',
			'post_status'    => 'publish',
			'posts_per_page' => -1,
			'fields'         => 'ids',
			'no_found_rows'  => true,
			'tax_query'      => array( array( 'taxonomy' => $t->taxonomy, 'field' => 'term_id', 'terms' => $t->term_id, 'include_children' => true ) ),
		) );
	}
	$cab  = do_blocks( '<!-- wp:woocommerce/breadcrumbs /--><!-- wp:query-title {"type":"archive","showPrefix":false} /--><!-- wp:woocommerce/store-notices /-->' );
	$desc = is_product_taxonomy() ? term_description() : '';
	return '<main class="km-ft-pagina">' . $cab . ( $desc ? '<div class="km-ft-desc">' . $desc . '</div>' : '' ) . km_ft_html( $ids ) . '</main>';
}, 10, 2 );

// Direcciones viejas de HUSKY con enlaces permanentes (/shop/swoof/pa_color-verde/product_brand-meetone/): 301 a la
// dirección nueva con parámetros, para no perder enlaces compartidos ni visitas de Google.
add_action( 'template_redirect', function () {
	$uri = isset( $_SERVER['REQUEST_URI'] ) ? wp_unslash( $_SERVER['REQUEST_URI'] ) : '';
	if ( false === strpos( $uri, '/swoof/' ) || ! preg_match( '#^(.*?)/swoof/([^?]*)#', $uri, $m ) ) {
		return;
	}
	$mapa = array( 'product_brand' => 'marca', 'product_cat' => 'categoria', 'pa_color' => 'color', 'pa_contorno' => 'contorno', 'pa_diametro' => 'diametro' );
	$q    = array();
	foreach ( array_filter( explode( '/', $m[2] ) ) as $seg ) {
		foreach ( $mapa as $tax => $param ) {
			if ( 0 === strpos( $seg, $tax . '-' ) ) {
				$q[ $param ] = str_replace( array( '-and-', '+' ), ',', substr( $seg, strlen( $tax ) + 1 ) );
			}
		}
		if ( 'onsales-salesonly' === $seg ) {
			$q['oferta'] = '1';
		}
	}
	wp_safe_redirect( add_query_arg( $q, home_url( trailingslashit( $m[1] ? $m[1] : '/shop' ) ) ), 301 );
	exit;
}, 1 );

// noindex: la página de prueba siempre; la tienda cuando lleva filtros en la dirección (contenido duplicado).
add_filter( 'rank_math/frontend/robots', function ( $r ) {
	if ( is_page( 'tienda-filtro-prueba' ) ) {
		$r['index'] = 'noindex';
	} elseif ( km_ft_es_pagina() ) {
		foreach ( array( 'marca', 'categoria', 'color', 'contorno', 'diametro', 'oferta', 'stock', 'q', 'orden', 'swoof' ) as $k ) {
			if ( isset( $_GET[ $k ] ) ) {
				$r['index'] = 'noindex';
				break;
			}
		}
	}
	return $r;
} );

add_action( 'rest_api_init', function () {
	register_rest_route( 'km/v1', '/filtro-tienda', array(
		'methods'             => array( 'GET', 'POST' ),
		'permission_callback' => function () { return current_user_can( 'manage_woocommerce' ); },
		'callback'            => function ( WP_REST_Request $r ) {
			if ( 'POST' === $r->get_method() ) {
				if ( null !== $r->get_param( 'en_tienda' ) ) {
					update_option( 'km_ft_en_tienda', $r->get_param( 'en_tienda' ) ? 1 : 0, true );
				}
				km_ft_construir();
			}
			list( $archivo, $url ) = km_ft_ruta();
			return array( 'estado' => get_option( 'km_ft_estado' ), 'ver' => (int) get_option( 'km_ft_ver' ), 'url' => $url, 'existe' => file_exists( $archivo ), 'proxima' => wp_next_scheduled( 'km_ft_reconstruir' ), 'en_tienda' => (bool) get_option( 'km_ft_en_tienda' ) );
		},
	) );
} );
