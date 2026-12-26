<?php
// KM: velocidad de las páginas de categoría (pedido del usuario, 30-nov-2026).
// Medido en celular con 4G lenta: Naturales FCP 3,2 s / LCP 6,0 s / CLS 0,35; Fantasía FCP 4,1 s / CLS 0,17.
//  1) Saltos de diseño: el texto se pintaba con la fuente del sistema y, al llegar Roboto (~3,5 s), cambiaba
//     de ancho y empujaba todo. Fuente de respaldo con las medidas de Roboto (size-adjust / ascent-override)
//     y precarga de Roboto en las páginas que no son ficha de producto (la portada ya la precargaba).
//  2) Banner de Naturales y Fantasía (elemento principal): en celular se ve un recorte vertical detrás de una
//     capa oscura, pero se bajaba el horizontal de 1536 px (157–180 KB). Ahora el celular baja un recorte
//     vertical de 720 px (55–59 KB) con <picture>.
// Mantenido desde el repo panel-control (web_snippets/km_velocidad.php).

add_action( 'wp_head', function () {
	// Medidas de Roboto sobre Arial (las mismas que usan Next.js/fontaine). En Android la fuente del sistema
	// ya es Roboto, así que ahí no hace falta respaldo.
	echo '<style id="km-fuente-respaldo">@font-face{font-family:"Roboto Fallback";src:local("Arial"),local("Helvetica Neue"),local("Helvetica"),local("Liberation Sans");size-adjust:100.3%;ascent-override:92.77%;descent-override:24.41%;line-gap-override:0%}'
		. 'body{--wp--preset--font-family--roboto:Roboto,"Roboto Fallback",sans-serif}'
		// Con el CSS combinado de LiteSpeed (30-nov) cambia el orden de las reglas y los contenedores
		// Spectra "alignfull" pasaban a ocupar todo el ancho; antes respetaban el margen lateral.
		. '.wp-block-uagb-container.alignfull{margin-left:0!important;margin-right:0!important}</style>' . "\n";
	$producto = function_exists( 'is_product' ) && is_product();
	if ( ! $producto && ! is_front_page() ) { // la portada ya la precarga 'KM: diseño y confianza'
		echo '<link rel="preload" href="/wp-content/uploads/fonts/Roboto-normal-latin.woff2" as="font" type="font/woff2" crossorigin>' . "\n";
	}
}, 2 );

// Recortes verticales para celular de los banners (bloque Cover). Clave: nombre del archivo horizontal.
if ( ! function_exists( 'km_banners_movil' ) ) {
	function km_banners_movil() {
		return array(
			'km-banner-naturales-v2' => array( '/wp-content/uploads/2026/11/km-banner-naturales-v2-movil.webp', 720, 867 ),
			'km-banner-fantasia-v2'  => array( '/wp-content/uploads/2026/11/km-banner-fantasia-v2-movil.webp', 720, 867 ),
		);
	}
}

add_filter( 'render_block_core/cover', function ( $html ) {
	if ( false === strpos( $html, 'km-banner-' ) || false !== strpos( $html, '<picture' ) ) {
		return $html;
	}
	foreach ( km_banners_movil() as $clave => $m ) {
		if ( false === strpos( $html, '/' . $clave ) ) {
			continue;
		}
		return preg_replace_callback( '/<img\b[^>]*wp-block-cover__image-background[^>]*>/i', function ( $x ) use ( $m ) {
			$src = '<source media="(max-width: 781px)" srcset="' . esc_url( home_url( $m[0] ) ) . '" width="' . $m[1] . '" height="' . $m[2] . '">';
			return '<picture>' . $src . $x[0] . '</picture>';
		}, $html, 1 );
	}
	return $html;
}, 30 );

// Opciones de optimización de CSS de LiteSpeed, para leerlas/cambiarlas desde el repo con respaldo
// (GET/POST /wp-json/km/v1/litespeed-css, solo administradores). Tras cambiar, purga la caché.
add_action( 'rest_api_init', function () {
	$claves = array( 'optm-css_min', 'optm-css_comb', 'optm-css_comb_ext_inl', 'optm-ucss', 'optm-ccss_per_url', 'optm-css_async', 'optm-css_async_inline', 'optm-css_font_display', 'optm-js_comb', 'optm-js_defer', 'optm-css_exc' );
	register_rest_route( 'km/v1', '/litespeed-css', array(
		'methods'             => array( 'GET', 'POST' ),
		'permission_callback' => function () { return current_user_can( 'manage_options' ); },
		'callback'            => function ( WP_REST_Request $r ) use ( $claves ) {
			if ( 'POST' === $r->get_method() ) {
				foreach ( (array) $r->get_json_params() as $k => $v ) {
					if ( in_array( $k, $claves, true ) ) {
						update_option( 'litespeed.conf.' . $k, $v );
					}
				}
				do_action( 'litespeed_purge_all' );
			}
			$out = array();
			foreach ( $claves as $k ) {
				$out[ $k ] = get_option( 'litespeed.conf.' . $k, null );
			}
			return $out;
		},
	) );
} );

// 26-dic-2026: «Acceder con Google» (Site Kit, 105 KB de accounts.google.com + aviso One Tap) solo en Mi cuenta,
// Finalizar compra y la tienda (/shop/), a pedido del usuario. En wp-login.php sigue igual.
add_filter( 'googlesitekit_sign-in-with-google_tag_blocked', function ( $bloqueado ) {
	if ( is_admin() || ! did_action( 'template_redirect' ) || ! function_exists( 'is_account_page' ) ) {
		return $bloqueado;
	}
	return ( is_account_page() || is_checkout() || ( is_shop() && ! is_search() ) ) ? $bloqueado : true;
} );
