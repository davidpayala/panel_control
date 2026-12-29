<?php
// KM: medición de WhatsApp (pedido del usuario, 29-dic-2026, para la campaña de Google Ads).
//  1) Cada clic a WhatsApp (enlaces wa.me y formulario flotante de Chaty) manda el evento «clic_whatsapp» a GA4.
//  2) Quien llegó desde un anuncio de Google (gclid/gbraid/wbraid o utm google/cpc, recordado 30 días en su
//     navegador) escribe con la frase «Hola, vi sus lentes en Google». El panel cuenta esos chats, sus ventas y la ganancia
//     con publicidad.py. A los demás visitantes no se les cambia nada.
// Mantenido desde el repo panel-control (web_snippets/km_medicion_whatsapp.php).

add_action( 'wp_footer', function () {
	?>
<script id="km-medicion-wsp" data-no-optimize="1" data-no-defer="1">
(function(){
	var FRASE='Hola, vi sus lentes en Google',CLAVE='km_anuncio',DIAS=30,ad=false;
	try{
		var q=new URLSearchParams(location.search);
		if(q.get('gclid')||q.get('gbraid')||q.get('wbraid')||(q.get('utm_source')==='google'&&q.get('utm_medium')==='cpc')){localStorage.setItem(CLAVE,String(Date.now()));}
		ad=Date.now()-Number(localStorage.getItem(CLAVE)||0)<DIAS*864e5;
	}catch(e){}
	function conFrase(t){
		t=(t||'').trim();
		if(t.indexOf(FRASE)===0){return t;}
		t=t.replace(/^hola[,.!]?\s*/i,'');
		return t?FRASE+'. '+t.charAt(0).toUpperCase()+t.slice(1):FRASE;
	}
	function medir(origen){
		window.dataLayer=window.dataLayer||[];
		var g=typeof window.gtag==='function'?window.gtag:function(){window.dataLayer.push(arguments);};
		g('event','clic_whatsapp',{origen:origen,desde_anuncio:ad?'si':'no'});
	}
	document.addEventListener('click',function(e){
		var a=e.target.closest&&e.target.closest('a[href*="wa.me/"],a[href*="whatsapp.com/send"]');
		if(!a){return;}
		try{if(ad){var u=new URL(a.href);u.searchParams.set('text',conFrase(u.searchParams.get('text')));a.href=u.toString().replace(/\+/g,'%20');}}catch(x){}
		medir('enlace');
	},true);
	document.addEventListener('submit',function(e){
		var f=e.target;
		if(!f.classList||!f.classList.contains('whatsapp-chaty-form')){return;}
		var i=f.querySelector('[name="text"]');
		if(ad&&i){i.value=conFrase(i.value);}
		medir('flotante');
	},true);
})();
</script>
	<?php
}, 99 );
