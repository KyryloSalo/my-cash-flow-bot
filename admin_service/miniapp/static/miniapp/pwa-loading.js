/* Context-shaped placeholders for reads only. Never wrap mutation confirmations. */
(function () {
  'use strict';
  const markup = (shape = 'rows', label = 'Завантажуємо дані…') => `<div class="pwa-skeleton pwa-skeleton--${shape}" role="status"><span class="pwa-loading-copy">${label}</span><div aria-hidden="true">${Array.from({length: shape === 'quote' ? 2 : 4}, (_, i) => `<span class="pwa-skeleton-line pwa-skeleton-line--${i}"></span>`).join('')}</div></div>`;
  function start(node, shape, label, replace = true) {
    if (!node) return;
    node.setAttribute('aria-busy', 'true');
    if (replace) node.innerHTML = markup(shape, label);
    else if (!node.querySelector(':scope > .pwa-skeleton')) node.insertAdjacentHTML('beforeend', markup(shape, label));
  }
  function end(node) {
    if (!node) return;
    node.removeAttribute('aria-busy');
    node.querySelectorAll(':scope > .pwa-skeleton').forEach(item => item.remove());
  }
  window.PwaLoading = {markup, start, end};
  const bootstrap = document.getElementById('loadingState');
  if (bootstrap) {
    const slot = document.createElement('div');
    bootstrap.append(slot);
    const update = () => {
      bootstrap.setAttribute('aria-busy', String(!bootstrap.hidden));
      if (bootstrap.hidden) end(slot);
      else start(slot, 'dashboard', document.querySelector('html')?.lang === 'en' ? 'Loading your financial overview…' : 'Завантажуємо фінансову картину…');
    };
    new MutationObserver(update).observe(bootstrap, {attributes:true, attributeFilter:['hidden']});
    update();
  }
}());
