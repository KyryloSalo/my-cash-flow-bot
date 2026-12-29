/* One Vydno header and dock. The server decides whether the second mode exists. */
(function () {
  'use strict';
  const byId = id => document.getElementById(id);
  const switcher = byId('appModeSwitch');
  const link = byId('modeInvestmentsLink');
  const slot = byId('investmentScreen');
  const assets = byId('investmentAssets').content;
  const styles = Array.from(assets.querySelectorAll('link'), node => node.cloneNode());
  const dock = document.querySelector('.bottom-nav');
  const financeButtons = Array.from(dock.children);
  const tabs = [
    ['dashboard', 'Дашборд', 'Dashboard'], ['portfolio', 'Портфель', 'Portfolio'],
    ['add', 'Додати', 'Add'], ['operations', 'Операції', 'Activity'], ['tax', 'Податки', 'Taxes']
  ];
  const investmentButtons = tabs.map(([name], index) => {
    // Reuse the actual five dock controls (including their SVGs) without the finance handlers.
    const button = financeButtons[index].cloneNode(true);
    delete button.dataset.target;
    button.dataset.invNav = name;
    button.addEventListener('click', () => selectTab(name));
    return button;
  });
  let showScreen, mounting, root, dialog;
  let generation = 0, financeScreen = 'overview', lastTab = 'dashboard';
  let investing = false, allowed = false, resume = false, portfolioStamp = '';
  const dashboard = byId('dashboardApp');
  const reconnect = byId('portfolioReconnect');
  const edited = new WeakSet();

  function markTab() {
    const current = root.classList.contains('mobile-add-page') ? 'add' : lastTab;
    for (const button of investmentButtons) {
      const active = button.dataset.invNav === current;
      button.classList.toggle('is-active', active);
      if (active) button.setAttribute('aria-current', 'page');
      else button.removeAttribute('aria-current');
    }
  }

  function closeDraft(force) {
    if (!dialog?.open) return true;
    const dirty = edited.has(dialog.querySelector('form')) || dialog.querySelector('#invConfirm, .inv-trade-review, .quick-picker[data-user-edited], .quick-trade[data-user-edited]');
    if (!force && dirty && !window.confirm('Є незбережений запис. Відкинути введене й перейти?')) return false;
    dialog.close();
    root.classList.remove('mobile-add-page');
    return true;
  }

  function selectTab(name) {
    if (!allowed || !investing) return;
    if (name === 'add' && dialog.open) return;
    if (!closeDraft(false)) return;
    if (name === 'add') {
      root.classList.add('mobile-add-page');
      byId('invAddBtn').click();
      if (!dialog.open) root.classList.remove('mobile-add-page');
    } else {
      root.querySelector(`.inv-tabs [data-inv-tab="${name}"]`).click();
    }
    markTab();
    window.scrollTo(0, 0);
  }

  function beforeScreen(target) {
    const next = target === 'investments';
    if (next && (!allowed || !root)) return false;
    if (!next) {
      ++generation; // Do not steal focus if a lazy load finishes after another navigation.
      if (investing && !closeDraft(!allowed)) return false;
      financeScreen = target;
    }
    if (investing === next) return true;
    investing = next;
    const uk = document.documentElement.lang === 'uk';
    if (investing) investmentButtons.forEach((button, i) => {
      button.querySelector('span').textContent = tabs[i][uk ? 1 : 2];
    });
    dock.replaceChildren(...(investing ? investmentButtons : financeButtons));
    dock.setAttribute('aria-label', investing ? link.textContent : (uk ? 'Навігація' : 'Navigation'));
    for (const button of switcher.children) {
      button.setAttribute('aria-pressed', String((button === link) === investing));
    }
    if (investing) markTab();
    return true;
  }

  async function mount() {
    // Deep links already have the same guarded template. Ordinary PWA entry
    // fetches only the screen, never another shell, session or navigation bar.
    if (!byId('investmentsApp')) {
      const response = await fetch('/app/investments/', {
        headers: {'X-Vydno-View': 'investment-screen'}, cache: 'no-store', redirect: 'error'
      });
      if (!response.ok) throw new Error('Investment view unavailable');
      const fragment = document.createElement('template');
      fragment.innerHTML = await response.text();
      const screen = fragment.content.firstElementChild;
      if (!screen?.matches('section#investmentsApp') || !allowed) throw new Error('Invalid investment view');
      if ((screen.dataset.portfolioContext || '') !== portfolioStamp) {
        dashboard.hidden = true;
        window.location.reload();
        throw new Error('Portfolio changed');
      }
      slot.replaceChildren(screen);
    }
    // Preserve the renderer dependency order; never evaluate fetched HTML as script.
    for (const source of assets.querySelectorAll('script')) {
      if (source.dataset.loaded) continue;
      await new Promise((resolve, reject) => {
        const script = document.createElement('script');
        script.src = source.getAttribute('src');
        script.onload = resolve;
        script.onerror = reject;
        document.head.append(script);
      });
      source.dataset.loaded = 'true';
    }
    root = byId('investmentsApp');
    dialog = byId('invDialog');
    // The investment renderer rejects writes until the current scope has loaded.
    // Reflect that in the real dock instead of swallowing a tap on Add.
    const add = investmentButtons.find(button => button.dataset.invNav === 'add');
    add.disabled = true;
    root.addEventListener('vydno:portfolio-clearing', () => { add.disabled = true; });
    root.addEventListener('vydno:investment-state', () => { add.disabled = false; });
    dialog.addEventListener('input', event => {
      if (event.target.form) edited.add(event.target.form);
    });
    dialog.addEventListener('close', () => {
      if (dialog.open) return;
      root.classList.remove('mobile-add-page');
      markTab();
    });
    root.addEventListener('click', event => {
      const tab = event.target.closest('[data-inv-tab]')?.dataset.invTab;
      if (!tab) return;
      lastTab = tab === 'funding' ? 'operations' : tab;
      markTab();
    });
    root.querySelector('.inv-tabs [data-inv-tab="dashboard"]').click();
  }

  async function openInvestments() {
    if (!allowed || investing) return;
    const current = ++generation;
    const error = byId('investmentNavigationError');
    error.hidden = true;
    link.setAttribute('aria-busy', 'true');
    try {
      if (!mounting) mounting = mount();
      await mounting;
      if (current === generation && allowed) {
        showScreen('investments');
        if (portfolioStamp) window.dispatchEvent(new Event('vydno:portfolio-opened'));
      }
    } catch (_) {
      mounting = null;
      if (current !== generation || !allowed) return;
      error.textContent = 'Не вдалося відкрити інвестиції. Перевірте з’єднання та спробуйте ще раз.';
      error.hidden = false;
    } finally {
      link.removeAttribute('aria-busy');
    }
  }

  function hasPortfolio() {
    return Boolean(portfolioStamp || byId('investmentsApp')?.dataset.portfolioContext);
  }

  function suspend() {
    if (!hasPortfolio()) return false;
    // Keep the draft in memory behind an inert, invisible view until the server
    // confirms that the same person still has the same portfolio and role.
    dashboard.inert = true;
    dashboard.style.visibility = 'hidden';
    if (dialog) dialog.style.visibility = 'hidden';
    return true;
  }

  function setAccess(granted, suspended, context = '') {
    const mounted = byId('investmentsApp');
    if (suspended && suspend()) return;
    if (granted && ((portfolioStamp && portfolioStamp !== context) ||
        (mounted && (mounted.dataset.portfolioContext || '') !== context))) {
      return resetProfile();
    }
    portfolioStamp = granted ? context : '';
    if (reconnect.open) reconnect.close();
    dashboard.inert = false;
    dashboard.style.removeProperty('visibility');
    dialog?.style.removeProperty('visibility');
    allowed = granted;
    switcher.classList.toggle('mode-switch', allowed);
    if (allowed) {
      if (!styles[0].isConnected) document.head.append(...styles);
      if (resume) {
        resume = false;
        openInvestments();
      }
      return;
    }
    ++generation;
    resume = suspended && (investing || resume);
    byId('investmentNavigationError').hidden = true;
    if (investing) showScreen(financeScreen, {restoring: true});
    if (root) root.dispatchEvent(new Event('vydno:investment-scope-changed'));
    styles.forEach(style => style.remove());
  }

  function resetProfile() {
    // Do not reveal stale finance data, even if only a deep link was mounted.
    dashboard.hidden = true;
    setAccess(false, false);
    window.location.reload();
  }

  function retryLater() {
    if (!suspend()) return false;
    if (!reconnect.open) reconnect.showModal();
    return true;
  }

  function setup(navigate) {
    showScreen = navigate;
    link.addEventListener('click', event => {
      if (event.ctrlKey || event.metaKey || event.shiftKey || event.altKey) return;
      event.preventDefault();
      openInvestments();
    });
    link.addEventListener('keydown', event => {
      if (event.key === ' ') { event.preventDefault(); link.click(); }
    });
    switcher.querySelector('[data-app-mode="finance"]').addEventListener('click', () => {
      ++generation;
      if (investing) showScreen(financeScreen);
    });
  }

  async function start(context) {
    if (!allowed) return;
    const direct = slot.hasAttribute('data-start-investments');
    if (!direct && !context) return;
    const params = new URLSearchParams(location.search);
    if (['screen', 'tab', 'section', 'notification_id', 'account-deletion'].some(key => params.has(key))) return;
    await openInvestments();
  }
  window.vydnoModes = {setup, beforeScreen, setAccess, start, suspend, retryLater, resetProfile,
    changed: value => Boolean(portfolioStamp && portfolioStamp !== value)};
}());
