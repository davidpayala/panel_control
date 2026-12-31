/* KM SEO: marca correcta en el schema de producto y páginas de marca (/marca/...) en español.
   Mantenido desde el repo panel-control (web_snippets/km_seo_marcas.php). */

if ( ! function_exists( 'km_marca_actual' ) ) {
	function km_marca_actual() {
		if ( ! function_exists( 'is_tax' ) || ! is_tax( 'product_brand' ) ) {
			return null;
		}
		$t = get_queried_object();
		return ( $t instanceof WP_Term ) ? $t : null;
	}
}

if ( ! function_exists( 'km_marca_nombre_largo' ) ) {
	function km_marca_nombre_largo( $t ) {
		return ( 'Otros' === $t->name ) ? 'Lentes de Contacto de Otras Marcas' : 'Lentes de Contacto ' . $t->name;
	}
}

// 1) Schema Product: la marca sale de la taxonomía "Marcas" (antes salía la categoría).
add_filter( 'rank_math/json_ld', function ( $data, $jsonld ) {
	if ( ! function_exists( 'is_product' ) || ! is_product() || ! is_array( $data ) ) {
		return $data;
	}
	$id    = get_queried_object_id();
	$marca = '';
	$terms = get_the_terms( $id, 'product_brand' );
	if ( $terms && ! is_wp_error( $terms ) ) {
		$marca = $terms[0]->name;
	}
	if ( '' === $marca || 'Otros' === $marca ) {
		$gla = (string) get_post_meta( $id, '_wc_gla_brand', true );
		if ( '' !== $gla ) {
			$marca = $gla;
		} elseif ( '' === $marca ) {
			$marca = 'KM Lentes';
		}
	}
	foreach ( $data as $k => $entity ) {
		if ( is_array( $entity ) && isset( $entity['@type'] ) && in_array( 'Product', (array) $entity['@type'], true ) ) {
			$data[ $k ]['brand'] = array( '@type' => 'Brand', 'name' => $marca );
		}
	}
	return $data;
}, 99, 2 );

// 2) Páginas de marca: título, descripción, H1 y texto de la marca.
add_filter( 'rank_math/frontend/title', function ( $title ) {
	$t = km_marca_actual();
	return $t ? km_marca_nombre_largo( $t ) . ' en Perú | KM Lentes' : $title;
}, 99 );

add_filter( 'rank_math/frontend/description', function ( $desc ) {
	$t = km_marca_actual();
	if ( ! $t ) {
		return $desc;
	}
	$txt = trim( preg_replace( '/\s+/', ' ', wp_strip_all_tags( term_description( $t ) ) ) );
	if ( '' === $txt ) {
		return $desc;
	}
	if ( mb_strlen( $txt ) > 155 ) {
		$txt = rtrim( mb_substr( $txt, 0, 152 ), " ,.;" ) . '...';
	}
	return $txt;
}, 99 );

add_filter( 'render_block_core/query-title', function ( $html ) {
	$t = km_marca_actual();
	if ( ! $t ) {
		return $html;
	}
	$html = str_replace( '>' . esc_html( $t->name ) . '<', '>' . esc_html( km_marca_nombre_largo( $t ) ) . '<', $html );
	$d    = term_description( $t );
	if ( $d ) {
		$html .= '<div class="km-marca-desc alignwide" style="margin-bottom:1.5em">' . wp_kses_post( $d ) . '</div>';
	}
	return $html;
} );

// 3) Marcas sin productos visibles (todo agotado/oculto): noindex y fuera del sitemap.
if ( ! function_exists( 'km_marca_visibles' ) ) {
	function km_marca_visibles( $term_id ) {
		$clave = 'km_marca_vis_' . (int) $term_id;
		$n     = get_transient( $clave );
		if ( false === $n ) {
			$q = new WP_Query( array(
				'post_type'      => 'product',
				'post_status'    => 'publish',
				'fields'         => 'ids',
				'posts_per_page' => 1,
				'no_found_rows'  => true,
				'tax_query'      => array(
					array( 'taxonomy' => 'product_brand', 'field' => 'term_id', 'terms' => (int) $term_id ),
					array( 'taxonomy' => 'product_visibility', 'field' => 'name', 'terms' => array( 'exclude-from-catalog' ), 'operator' => 'NOT IN' ),
				),
			) );
			$n = count( $q->posts );
			set_transient( $clave, $n, 6 * HOUR_IN_SECONDS );
		}
		return (int) $n;
	}
}

add_filter( 'rank_math/frontend/robots', function ( $robots ) {
	$t = km_marca_actual();
	if ( $t && 0 === km_marca_visibles( $t->term_id ) ) {
		$robots['index'] = 'noindex';
	}
	return $robots;
}, 99 );

add_filter( 'rank_math/sitemap/entry', function ( $url, $type, $object ) {
	if ( 'term' === $type && $object instanceof WP_Term && 'product_brand' === $object->taxonomy
		&& 0 === km_marca_visibles( $object->term_id ) ) {
		return false;
	}
	return $url;
}, 99, 3 );

// 4) Marcas con página propia (decisión del usuario 14-dic-2026): la página /marca/… cede ante la página
//    principal de la marca (canonical hacia ella y fuera del sitemap), para que no compitan en Google.
if ( ! function_exists( 'km_marca_pagina_principal' ) ) {
	function km_marca_pagina_principal( $slug ) {
		$paginas = array(
			'freshlady' => '/lentes-de-contacto-freshlady/',
			'meetone'   => '/lentes-de-contacto-meetone/',
			// Marcas que no son naturales: a la portada (pedido #7 del usuario en el grupo SEO, 19-dic-2026).
			'magister'  => '/',
			'uyaai'     => '/',
		);
		return isset( $paginas[ $slug ] ) ? home_url( $paginas[ $slug ] ) : '';
	}
}

add_filter( 'rank_math/frontend/canonical', function ( $canonical ) {
	$t = km_marca_actual();
	if ( $t ) {
		$principal = km_marca_pagina_principal( $t->slug );
		if ( $principal ) {
			return $principal;
		}
	}
	return $canonical;
}, 99 );

add_filter( 'rank_math/sitemap/entry', function ( $url, $type, $object ) {
	if ( 'term' === $type && $object instanceof WP_Term && 'product_brand' === $object->taxonomy
		&& km_marca_pagina_principal( $object->slug ) ) {
		return false;
	}
	return $url;
}, 100, 3 );

// 5) Direcciones con ?add-to-cart= (decisión del usuario 14-dic-2026): WooCommerce las bloquea en el
//    robots.txt, así que Google las indexaba sin poder ver que son copias de la ficha. Se quitan esas
//    líneas del robots.txt y esas direcciones se marcan noindex para que Google las saque.
add_filter( 'robots_txt', function ( $salida ) {
	$lineas = preg_split( '/\r\n|\r|\n/', (string) $salida );
	$lineas = array_filter( $lineas, function ( $l ) {
		return false === strpos( $l, 'add-to-cart=' );
	} );
	return implode( PHP_EOL, $lineas );
}, 99 );

add_action( 'send_headers', function () {
	if ( isset( $_GET['add-to-cart'] ) ) {
		header( 'X-Robots-Tag: noindex, follow', true );
	}
} );

// 6) Envío y política de cambios en los datos que lee Google (26-dic-2026, aprobado por el usuario).
//    Envío: la tarifa más baja disponible en todo el Perú según km_envios.php (lentes gratis, solo accesorios S/ 10).
//    Si cambian esas tarifas, cambian aquí solas. No se declara plazo de entrega: a provincias depende de la agencia.
//    Cambios: solo se enlaza la política. No se declara un plazo de devolución porque las 24 h son para reportar
//    problemas, no una devolución libre.
add_filter( 'rank_math/json_ld', function ( $data, $jsonld ) {
	if ( ! is_array( $data ) ) {
		return $data;
	}
	$producto = function_exists( 'is_product' ) && is_product();
	foreach ( $data as $k => $e ) {
		if ( ! is_array( $e ) || empty( $e['@type'] ) ) {
			continue;
		}
		$tipos = (array) $e['@type'];
		if ( in_array( 'OnlineStore', $tipos, true ) ) {
			$data[ $k ]['hasMerchantReturnPolicy'] = array(
				'@type'              => 'MerchantReturnPolicy',
				'merchantReturnLink' => home_url( '/reembolso_devoluciones/' ),
			);
		}
		if ( $producto && in_array( 'Product', $tipos, true ) && ! empty( $e['offers']['@type'] )
			&& function_exists( 'km_env_tarifas' ) && function_exists( 'km_env_es_lente' ) ) {
			$t = km_env_tarifas();
			if ( isset( $t['shalom'][2], $t['shalom'][3] ) ) {
				$costo = km_env_es_lente( get_queried_object_id() ) ? $t['shalom'][2] : $t['shalom'][3];
				$data[ $k ]['offers']['shippingDetails'] = array(
					'@type'               => 'OfferShippingDetails',
					'shippingRate'        => array( '@type' => 'MonetaryAmount', 'value' => (string) $costo, 'currency' => 'PEN' ),
					'shippingDestination' => array( '@type' => 'DefinedRegion', 'addressCountry' => 'PE' ),
				);
			}
		}
	}
	return $data;
}, 100, 2 );

// 7) Productos con la foto de la caja como principal (para Google Shopping): al compartir el enlace y en el catálogo de
//    Facebook/Instagram sale la foto de publicidad. La fija el panel (imagenes_producto.py) en _km_foto_publicidad.
if ( ! function_exists( 'km_foto_publicidad' ) ) {
	function km_foto_publicidad( $id ) {
		$u = $id ? (string) get_post_meta( $id, '_km_foto_publicidad', true ) : '';
		return 0 === strpos( $u, 'https://' ) ? $u : '';
	}
}
foreach ( array( 'facebook', 'twitter' ) as $km_red ) {
	add_filter( "rank_math/opengraph/{$km_red}/image", function ( $url ) {
		$u = ( function_exists( 'is_product' ) && is_product() ) ? km_foto_publicidad( get_queried_object_id() ) : '';
		return $u ? $u : $url;
	}, 99 );
}
add_filter( 'facebook_for_woocommerce_integration_prepare_product', function ( $datos, $id ) {
	if ( ! is_array( $datos ) ) {
		return $datos;
	}
	$u = km_foto_publicidad( $id );
	if ( ! $u && wp_get_post_parent_id( $id ) ) {
		$u = km_foto_publicidad( wp_get_post_parent_id( $id ) );
	}
	if ( $u ) {
		foreach ( array( 'image_link', 'image_url' ) as $k ) {
			if ( isset( $datos[ $k ] ) && is_string( $datos[ $k ] ) ) {
				$datos[ $k ] = $u;
			}
		}
	}
	return $datos;
}, 99, 2 );
