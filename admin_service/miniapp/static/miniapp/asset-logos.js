/* Same-origin brand catalog. See asset-logos/README.md and manifest.json. */
(function (root) {
  'use strict';
  const catalog = text => Object.freeze(Object.fromEntries(text.trim().split(/\s+/).map(row => row.split(':'))));
  const stocks = catalog(`
    AAPL:apple MSFT:microsoft GOOGL:google GOOG:google AMZN:amazon NVDA:nvidia META:meta TSLA:tesla
    SAP.DE:sap AIR.PA:airbus VOD.L:vodafone ADBE:adobe ORCL:oracle INTC:intel AMD:amd NFLX:netflix
    KO:cocacola PEP:pepsico DIS:disney JPM:jpmorganchase QCOM:qualcomm CSCO:cisco IBM:ibm DELL:dell HPQ:hp
    CRM:salesforce INTU:intuit AVGO:broadcom PYPL:paypal V:visa MA:mastercard WMT:walmart TGT:target
    SBUX:starbucks MCD:mcdonalds NKE:nike ADS.DE:adidas SONY:sony 7974.T:nintendo RBLX:roblox SPOT:spotify
    UBER:uber LYFT:lyft ABNB:airbnb EXPE:expedia TRIP:tripadvisor DASH:doordash RDDT:reddit PINS:pinterest
    ZM:zoom NET:cloudflare FSLY:fastly DDOG:datadog SNOW:snowflake MDB:mongodb OKTA:okta ASAN:asana U:unity
    F:ford GM:generalmotors TM:toyota HMC:honda 005380.KS:hyundai BMW.DE:bmw MBG.DE:mercedes
    VOW3.DE:volkswagen RACE:ferrari SHEL:shell SHEL.L:shell SIE.DE:siemens ARM:arm NXPI:nxp STM:stmicroelectronics
    LOGI:logitech GRMN:garmin 6752.T:panasonic 005930.KS:samsung 066570.KS:lg 6753.T:sharp RNO.PA:renault
    BIDU:baidu EBAY:ebay ETSY:etsy SHOP:shopify
  `);
  const funds = catalog(`VTI:vanguard BND:vanguard VEA:vanguard VOO:vanguard VT:vanguard VUG:vanguard VYM:vanguard`);
  const crypto = catalog(`
    BTC:bitcoin ETH:ethereum SOL:solana BNB:binance XRP:ripple ADA:cardano DOGE:dogecoin LTC:litecoin
    LINK:chainlink DOT:polkadot XLM:stellar POL:polygon XMR:monero OP:optimism NEAR:near USDT:tether ICP:internetcomputer
  `);
  const raster = Object.freeze({disney:'Disney', pepsico:'PepsiCo', jpmorganchase:'JPMorgan Chase', vanguard:'Vanguard'});
  const aliases = Object.freeze({BTCUSDT: 'BTC', ETHUSDT: 'ETH', SOLUSDT: 'SOL',
    'BTC-USD': 'BTC', 'ETH-USD': 'ETH', 'SOL-USD': 'SOL'});
  const pictograms = Object.freeze({
    stock: ['#eaf2ee', '#32624e', '<path d="M4 4v16h16M7 15l4-4 3 2 5-6m-4 0h4v4"/>'],
    etf: ['#eaf0f7', '#3b567c', '<path d="m12 4 8 4-8 4-8-4 8-4Zm-8 8 8 4 8-4m-16 4 8 4 8-4"/>'],
    crypto: ['#f0edf8', '#604c87', '<path d="m12 3 8 4.5v9L12 21l-8-4.5v-9L12 3Zm0 4 4 5-4 5-4-5 4-5Z"/>'],
    other: ['#eef1ee', '#506359', '<path d="M5 5h5v5H5zm9 0h5v5h-5zm-9 9h5v5H5zm9 0h5v5h-5z"/>']
  });
  const own = (object, key) => Object.prototype.hasOwnProperty.call(object, key);
  const escape = value => String(value == null ? '' : value).replace(/[&<>"']/g, char => ({'&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;'}[char]));
  const token = value => typeof value === 'string' ? value.trim().toUpperCase() : '';
  let base = '/static/miniapp/asset-logos/';
  const doc = root.document;
  if (doc && doc.currentScript && doc.currentScript.src) {
    const url = new URL('asset-logos/', doc.currentScript.src);
    if (url.origin === root.location.origin) base = url.pathname;
  }
  function resolve(instrument) {
    const row = typeof instrument === 'string' ? {ticker: instrument} : instrument || {};
    const candidates = [row, ...(Array.isArray(row.listings) ? row.listings : [])];
    for (const listing of candidates) {
      const symbol = token(listing?.ticker || listing?.symbol);
      if (!symbol) continue;
      const type = row.asset_type;
      let key = own(aliases, symbol) ? aliases[symbol] : symbol;
      // Binance listing data supplies the exact native quote, unlike arbitrary ticker suffixes.
      const quote = token(listing.currency);
      if (type === 'crypto' && token(listing.exchange) === 'BINANCE' && /^[A-Z0-9]{2,12}$/.test(quote) && symbol.endsWith(quote)) {
        key = symbol.slice(0, -quote.length);
      }
      const table = type === 'crypto' ? crypto : type === 'etf' ? funds : type === 'stock' ? stocks : null;
      const allowed = type ? table && own(table, key) ? table : null : [stocks, funds, crypto].find(map => own(map, key));
      if (!allowed) continue;
      const slug = allowed[key], isRaster = own(raster, slug), kind = allowed === funds ? 'issuer' : 'brand';
      return Object.freeze({symbol:key, slug, kind, name: isRaster ? raster[slug] : String(row.name || key), src:base + slug + (isRaster ? '.png' : '.svg')});
    }
    return null;
  }
  function render(instrument, options) {
    const row = typeof instrument === 'string' ? {ticker: instrument} : instrument || {};
    const logo = resolve(instrument);
    const opts = options || {};
    const size = Number.isFinite(opts.size) ? Math.max(16, Math.min(96, Math.round(opts.size))) : 32;
    const label = String(row.name || row.ticker || row.symbol || logo?.symbol || 'Актив');
    const type = own(pictograms, row.asset_type) ? row.asset_type : 'other';
    const [background, color, path] = pictograms[type], glyphSize = Math.round(size * .53);
    const cls = 'asset-logo' + (typeof opts.className === 'string' ? ' ' + opts.className.replace(/[^a-zA-Z0-9 _-]/g, '') : '');
    const box = `display:inline-flex;align-items:center;justify-content:center;flex-shrink:0;position:relative;overflow:hidden;width:${size}px;height:${size}px;border-radius:9px;background:${background};color:${color};vertical-align:middle`;
    const glyph = `<svg aria-hidden="true" focusable="false" viewBox="0 0 24 24" width="${glyphSize}" height="${glyphSize}" fill="none" stroke="currentColor" stroke-width="1.75" stroke-linecap="round" stroke-linejoin="round">${path}</svg>`;
    const image = logo ? `<img data-asset-logo-image src="${escape(logo.src)}" alt="" aria-hidden="true" width="${size}" height="${size}" loading="lazy" decoding="async" style="position:absolute;inset:0;width:100%;height:100%;object-fit:contain;box-sizing:border-box;padding:${Math.max(2, Math.round(size * .11))}px;background:#fff">` : '';
    const mark = logo ? ` data-asset-logo="${logo.slug}"${logo.kind === 'issuer' ? ` data-asset-logo-kind="issuer" title="${escape('Емітент: ' + logo.name)}"` : ''}` : ` data-asset-logo-fallback="${type}"`;
    return `<span class="${escape(cls)}" role="img" aria-label="${escape(label)}" data-asset-logo-type="${type}"${mark} style="${box}">${glyph}${image}</span>`;
  }
  // Failed images reveal the existing type pictogram, without any remote retries.
  if (doc) doc.addEventListener('error', event => {
    const image = event.target;
    if (image && image.tagName === 'IMG' && image.hasAttribute('data-asset-logo-image')) {
      const parent = image.parentElement;
      if (parent) {
        parent.removeAttribute('data-asset-logo');
        parent.removeAttribute('data-asset-logo-kind');
        parent.removeAttribute('title');
        parent.setAttribute('data-asset-logo-fallback', parent.getAttribute('data-asset-logo-type') || 'other');
      }
      image.remove();
    }
  }, true);
  root.AssetLogos = Object.freeze({resolve, render});
})(typeof window === 'undefined' ? globalThis : window);
