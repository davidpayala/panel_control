<?php
// KM: accesibilidad (revisión del 30-nov-2026 con axe-core / PageSpeed, celular).
//  1) Enlaces de imagen sin nombre (portada: Catálogo y Liquidación; Fantasía: Cosplay, Escleras, Naruto,
//     Kimetsu): la imagen tenía alt="" y role="presentation". Se les pone un texto alternativo descriptivo
//     (también ayuda al SEO de imágenes).
//  2) Franja superior en celular: enlaces de 18 px de alto (mínimo 24 px para tocar con el dedo).
//  3) Precio tachado de las tarjetas en gris claro (#8a98a3, contraste 2,9:1): pasa a #5f6d78 (5,4:1).
//  4) Carrito lateral cerrado con aria-hidden="true" pero con botones enfocables: se marca "inert"
//     mientras está cerrado (el lector de pantalla y el teclado lo ignoran) y se quita al abrirlo.
//  5) Portada: los títulos de las 3 fichas (Naturales, Fantasía, Accesorios) eran h3 justo después del h1;
//     pasan a h2 con el mismo aspecto.
//  6) Cabecera: había un <header> dentro de otro <header>; el interno pasa a <div>.
//  7) Paginación de cada color en Fantasía: cada <nav> recibe un nombre distinto.
// Mantenido desde el repo panel-control (web_snippets/km_accesibilidad.php).

if ( ! function_exists( 'km_a11y_alt_enlace' ) ) {
	function km_a11y_alt_enlace( $href ) {
		$mapa = array(
			'/shop/'                          => 'Catálogo completo de lentes de contacto KM Lentes',
			'/lentes-de-contacto-en-oferta/'  => 'Liquidación de lentes de contacto: hasta 50 % de descuento',
			'/lentes-fantasia/lentes-crazy/'  => 'Lentes de contacto Cosplay estándar de 14 a 16 mm',
			'/lentes-fantasia/escleras/'      => 'Lentes de contacto escleras de 17 a 22 mm',
			'/lentes-de-contacto-naruto/'     => 'Lentes de contacto de Naruto',
			'/lentes-de-contacto-kimetsu/'    => 'Lentes de contacto de Kimetsu no Yaiba',
		);
		foreach ( $mapa as $fin => $texto ) {
			if ( substr( untrailingslashit( $href ), -strlen( untrailingslashit( $fin ) ) ) === untrailingslashit( $fin ) ) {
				return $texto;
			}
		}
		// Respaldo: el último tramo de la URL, legible ("lentes-crazy" -> "Lentes crazy").
		$slug = basename( untrailingslashit( wp_parse_url( $href, PHP_URL_PATH ) ?: '' ) );
		return $slug ? ucfirst( str_replace( '-', ' ', $slug ) ) : '';
	}
}

// 1) Imagen enlazada con alt vacío -> alt descriptivo.
add_filter( 'render_block', function ( $html, $block ) {
	$tipo = $block['blockName'] ?? '';
	if ( ( 'core/image' !== $tipo && 'uagb/image' !== $tipo ) || false === strpos( $html, 'alt=""' ) || false === strpos( $html, '<a ' ) ) {
		return $html;
	}
	return preg_replace_callback( '#(<a\b[^>]*href="([^"]+)"[^>]*>\s*)(<img\b[^>]*>)#i', function ( $m ) {
		$img = $m[3];
		if ( false === strpos( $img, 'alt=""' ) ) {
			return $m[0];
		}
		$alt = km_a11y_alt_enlace( $m[2] );
		if ( '' === $alt ) {
			return $m[0];
		}
		$img = str_replace( 'alt=""', 'alt="' . esc_attr( $alt ) . '"', $img );
		$img = preg_replace( '/\srole="presentation"/', '', $img );
		return $m[1] . $img;
	}, $html );
}, 15, 2 );

// 5) Portada: títulos de las fichas de categoría h3 -> h2 (mismo aspecto: la clase uagb-ifb-title manda).
add_filter( 'render_block_uagb/info-box', function ( $html, $block ) {
	if ( ! is_front_page() || ! in_array( $block['attrs']['block_id'] ?? '', array( 'fjynstpk', 'cvxxud57', 'nf0kxte6' ), true ) ) {
		return $html;
	}
	return preg_replace( '#<h3(\s+class="uagb-ifb-title"[^>]*)>(.*?)</h3>#s', '<h2$1>$2</h2>', $html, 1 );
}, 10, 2 );

// 6) <header> anidado: el grupo km-header (dentro de la parte de plantilla <header>) pasa a <div>.
add_filter( 'render_block_core/group', function ( $html, $block ) {
	if ( false === strpos( $block['attrs']['className'] ?? '', 'km-header' ) || 0 !== strpos( ltrim( $html ), '<header' ) ) {
		return $html;
	}
	$html = preg_replace( '/^\s*<header\b/', '<div', $html, 1 );
	return preg_replace( '#</header>\s*$#', '</div>', $html, 1 );
}, 10, 2 );

// 7) Cada paginación de productos con un nombre propio: el color de su sección (si no, un número).
add_filter( 'render_block_core/query-pagination', function ( $html, $block, $instancia = null ) {
	static $n = 0;
	$n++;
	$nombres = array();
	$q       = ( $instancia && isset( $instancia->context['query'] ) ) ? (array) $instancia->context['query'] : array();
	foreach ( (array) ( $q['woocommerceAttributes'] ?? array() ) as $a ) {
		$t = get_term( (int) ( $a['termId'] ?? 0 ) );
		if ( $t && ! is_wp_error( $t ) ) {
			$nombres[] = $t->name;
		}
	}
	$etq = $nombres ? 'Más modelos: ' . implode( ' / ', $nombres ) : 'Más modelos, grupo ' . $n;
	if ( preg_match( '/<nav\b[^>]*aria-label="/', $html ) ) {
		return preg_replace( '/(<nav\b[^>]*aria-label=")[^"]*"/', '${1}' . esc_attr( $etq ) . '"', $html, 1 );
	}
	return preg_replace( '/<nav\b/', '<nav aria-label="' . esc_attr( $etq ) . '"', $html, 1 );
}, 10, 3 );

// 4) Carrito lateral: inert mientras está cerrado (en el HTML inicial y al abrir/cerrar).
add_filter( 'render_block_woocommerce/mini-cart', function ( $html ) {
	return preg_replace( '/<div\b(?=[^>]*aria-hidden="true")(?=[^>]*wc-block-mini-cart__drawer)/', '<div inert', $html, 1 );
} );

add_action( 'wp_footer', function () {
	echo '<script id="km-a11y-carrito">(function(){var s=".wc-block-mini-cart__drawer";function f(d){if(d.getAttribute("aria-hidden")==="true"){d.setAttribute("inert","")}else{d.removeAttribute("inert")}}'
		. 'document.querySelectorAll(s).forEach(function(d){f(d);new MutationObserver(function(){f(d)}).observe(d,{attributes:true,attributeFilter:["aria-hidden"]})})})();</script>' . "\n";
}, 99 );

add_action( 'wp_head', function () {
	echo '<style id="km-a11y">'
		// 2) Franja superior: área táctil de al menos 24 px de alto.
		. '.km-topbar a{display:inline-flex;align-items:center;min-height:24px;padding:3px 0}'
		// 3) Precio tachado con contraste suficiente.
		. 'li.wc-block-product .wc-block-components-product-price del,li.wc-block-product .wc-block-components-product-price del *{color:#5f6d78!important}'
		// 5) Títulos de las fichas convertidos a h2: mismo aspecto que como h3 (medido el 30-nov: 18,72 px, 700).
		. '.home h2.uagb-ifb-title{font-size:18.72px;line-height:22.46px;font-weight:700}'
		. '</style>' . "\n";
}, 40 );
