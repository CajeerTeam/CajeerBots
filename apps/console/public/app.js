import { mountExplorer, clearExplorerState } from './explorer.js';
const base = '/console';
const app = document.querySelector('#app');
const routes = Object.freeze({ overview: 'Обзор', communities: 'Сообщества', bots: 'Боты', users: 'Пользователи', roles: 'Роли', admins: 'Администраторы', sessions: 'Сеансы', settings: 'Настройки', secrets: 'Секреты', diagnostics: 'Диагностика', ai: 'AI Assistant', profile: 'Профиль' });
let session = null;
let communityId = null;
let requestCounter = 0;

function node(tag, className = '', content = '') {
  const item = document.createElement(tag);
  if (className) item.className = className;
  if (content !== '') item.textContent = String(content);
  return item;
}
function append(parent, ...children) { parent.append(...children); return parent; }
function whenEmpty(value, fallback = 'Нет данных') { return value === undefined || value === null || value === '' ? fallback : String(value); }
function formatDate(value) { const date = new Date(value); return Number.isNaN(date.getTime()) ? '—' : new Intl.DateTimeFormat('ru', { dateStyle: 'medium', timeStyle: 'short' }).format(date); }
function showError(parent, message) { parent.append(node('p', 'notice error', message)); }
function button(text, onClick, className = 'btn') { const b = node('button', className, text); b.type = 'button'; b.addEventListener('click', onClick); return b; }
function heading(title, description = '') {
  const box = node('div', 'page-heading'); box.append(node('h1', '', title));
  if (description) box.append(node('p', 'muted', description)); return box;
}
function chip(text, ok = false) { return node('span', `chip ${ok ? 'chip-good' : ''}`, text); }
function card(title = '') { const el = node('section', 'card'); if (title) el.append(node('h2', '', title)); return el; }
function detail(label, value) { const row = node('div', 'detail'); row.append(node('dt', '', label), node('dd', '', whenEmpty(value))); return row; }
function loading(target) { target.replaceChildren(node('p', 'muted', 'Загрузка данных…')); }
function unauthorized() { clearExplorerState(); session = null; window.history.replaceState(null, '', `${base}/login`); renderLogin(); }
async function api(path, options = {}) {
  let response;
  try { response = await fetch(`${base}/api/${path}`, { credentials: 'same-origin', headers: { accept: 'application/json', ...(options.body ? { 'content-type': 'application/json' } : {}), ...(options.csrf ? { 'x-csrf-token': options.csrf } : {}) }, ...options }); }
  catch { throw new Error('Веб-сервер недоступен. Проверьте соединение.'); }
  let data = null;
  try { data = await response.json(); } catch { /* 204 or invalid upstream */ }
  if (!response.ok) {
    if (response.status === 401 && !path.includes('session/login')) unauthorized();
    const message = data?.message ?? data?.error ?? `Ошибка HTTP ${response.status}`;
    throw new Error(typeof message === 'string' ? message : `Ошибка HTTP ${response.status}`);
  }
  return data;
}
function navigate(route) {
  if (!(route in routes)) return;
  window.history.pushState(null, '', `${base}/${route}`);
  renderShell(route);
}
function currentRoute() { const route = location.pathname.slice(`${base}/`.length); return Object.hasOwn(routes, route) ? route : 'overview'; }
function textField(labelText, type, name, autocomplete, required = false) {
  const wrap = node('label', 'field'); wrap.append(node('span', '', labelText));
  const input = node('input'); input.type = type; input.name = name; input.autocomplete = autocomplete; input.required = required;
  wrap.append(input); return wrap;
}
function renderLogin() {
  app.replaceChildren();
  const area = node('main', 'login-layout'); const form = node('form', 'login-card');
  form.append(node('div', 'brand-symbol', 'C'), node('h1', '', 'CajeerBots'), node('p', 'muted', 'Management Console · вход администратора'));
  form.append(textField('Электронная почта', 'email', 'email', 'username', true));
  form.append(textField('Пароль', 'password', 'password', 'current-password', true));
  const optional = node('details', 'two-factor');
  optional.append(node('summary', '', 'Двухфакторная аутентификация'));
  optional.append(textField('Код приложения (TOTP)', 'text', 'code', 'one-time-code'));
  optional.append(textField('Резервный код (вместо TOTP)', 'text', 'recoveryCode', 'off'));
  form.append(optional);
  const error = node('div', 'form-error'); error.setAttribute('role', 'alert');
  const submit = node('button', 'btn primary full', 'Войти'); submit.type = 'submit';
  form.append(error, submit);
  form.addEventListener('submit', async (event) => {
    event.preventDefault(); error.textContent = ''; submit.disabled = true; submit.textContent = 'Проверка…';
    const values = new FormData(form);
    try {
      await api('session/login', { method: 'POST', body: JSON.stringify({ email: String(values.get('email')), password: String(values.get('password')), ...(String(values.get('code') ?? '').trim() ? { code: String(values.get('code')).trim() } : {}), ...(String(values.get('recoveryCode') ?? '').trim() ? { recoveryCode: String(values.get('recoveryCode')).trim() } : {}) }) });
      session = await api('session');
      window.history.replaceState(null, '', `${base}/overview`); renderShell('overview');
    } catch (reason) { error.textContent = reason.message; }
    finally { submit.disabled = false; submit.textContent = 'Войти'; }
  });
  area.append(form); app.append(area);
}
async function logout() {
  try {
    // Refresh-bound CSRF changes after an automatic token rotation.
    const current = await api('session');
    await api('session/logout', { method: 'POST', body: '{}', csrf: current.csrfToken });
  } catch (reason) {
    // A disconnected backend must not be presented as a completed logout.
    if (session) return window.alert(`Не удалось завершить сеанс: ${reason.message}`);
  }
  unauthorized();
}
function renderShell(route) {
  if (!session) return renderLogin();
  app.replaceChildren();
  const skip = node('a', 'skip-link', 'Перейти к содержимому'); skip.href = '#console-content'; app.append(skip);
  const shell = node('div', 'shell'); const aside = node('aside', 'sidebar');
  const brand = node('div', 'brand'); brand.append(node('span', 'brand-symbol small', 'C'), node('span', '', 'CajeerBots')); aside.append(brand);
  aside.append(node('div', 'sidebar-label', 'УПРАВЛЕНИЕ'));
  const nav = node('nav'); nav.setAttribute('aria-label', 'Основная навигация');
  for (const [key, name] of Object.entries(routes)) {
    const link = node('a', `nav-link ${key === route ? 'active' : ''}`, name);
    link.href = `${base}/${key}`;
    if (key === route) link.setAttribute('aria-current', 'page');
    link.addEventListener('click', (event) => { if (!event.metaKey && !event.ctrlKey && !event.shiftKey && !event.altKey) { event.preventDefault(); navigate(key); } });
    nav.append(link);
  }
  aside.append(nav, node('div', 'sidebar-foot', 'Версия 1.1.1'));
  const main = node('main', 'main');
  const top = node('header', 'topbar'); top.append(node('span', 'breadcrumb', `Консоль / ${routes[route]}`));
  top.append(node('span', 'identity', whenEmpty(session.account?.displayName, session.account?.email ?? 'Администратор')), button('Выйти', logout, 'btn outline compact')); 
  main.append(top);
  const content = node('div', 'content'); content.id = 'console-content'; content.tabIndex = -1; main.append(content); shell.append(aside, main); app.append(shell);
  const requestId = ++requestCounter;
  const alive = () => requestId === requestCounter && session !== null;
  if (route === 'overview') renderOverview(content, alive);
  else if (route === 'communities') renderCommunities(content, alive);
  else if (route === 'bots') renderBots(content, alive);
  else if (route === 'users') renderUsers(content, alive);
  else if (route === 'roles') renderRoles(content, alive);
  else if (route === 'admins') renderAdmins(content, alive);
  else if (route === 'sessions') renderSessions(content, alive);
  else if (route === 'settings') renderSettings(content, alive);
  else if (route === 'secrets') renderSecrets(content, alive);
  else if (route === 'diagnostics') renderDiagnostics(content, alive);
  else if (route === 'ai') renderAi(content, alive);
  else renderProfile(content);
}
async function renderOverview(target, alive) {
  target.replaceChildren();
  const title = heading('Обзор платформы', 'Фактические данные подключённой инсталляции. Нет доступа — не означает ноль.');
  const toolbar = node('div', 'dashboard-bar');
  const updated = node('span', 'muted small-text', 'Данные ещё не получены');
  const refresh = button('Обновить показатели', () => renderOverview(target, alive), 'btn outline compact');
  toolbar.append(updated, refresh); target.append(title, toolbar);
  const body = node('div', 'stack'); target.append(body); loading(body);
  const tasks = await Promise.allSettled([
    api('data/communities'), api('data/health'), api('data/system'),
    api('data/observability/summary'), api('data/observability/incidents')
  ]);
  if (!alive()) return;
  const value = index => tasks[index].status === 'fulfilled' ? tasks[index].value : null;
  const communities = Array.isArray(value(0)) ? value(0) : null;
  const health = value(1), system = value(2), observability = value(3), incidents = value(4);
  updated.textContent = `Обновлено: ${formatDate(new Date())}`;
  body.replaceChildren();
  const tiles = node('div', 'metrics');
  for (const [label, result] of [
    ['Доступные сообщества', communities ? communities.length : 'Нет доступа'],
    ['Состояние API', health ? (health.status === 'ok' ? 'Работает' : whenEmpty(health.status, 'Ошибка')) : 'Нет данных'],
    ['Версия платформы', system?.version ?? 'Нет данных'],
    ['Правила оповещений', observability?.activeAlertRules ?? 'Нет доступа'],
    ['Инциденты', Array.isArray(incidents) ? incidents.length : 'Нет доступа']
  ]) {
    const tile = card(); tile.classList.add('metric');
    tile.append(node('span', 'muted', label), node('strong', '', result)); tiles.append(tile);
  }
  body.append(tiles);
  if (communities === null) showError(body, 'Нет данных о сообществах: проверьте полномочия и соединение.');
  if (!health) showError(body, 'Не удалось прочитать состояние API.');
  const chooser = card('Боты выбранного сообщества'); body.append(chooser);
  if (communities?.length) {
    if (!communities.some(c => c.id === communityId)) communityId = communities[0].id;
    const select = formSelect(communities.map(c => [c.id, whenEmpty(c.title, c.slug)]));
    select.value = communityId; select.setAttribute('aria-label', 'Сообщество для сводки ботов');
    chooser.append(select);
    const botPanel = node('div', 'dashboard-bots'); chooser.append(botPanel);
    let sequence = 0;
    const load = async () => {
      const serial = ++sequence, id = select.value; communityId = id; loading(botPanel);
      const results = await Promise.allSettled([
        api(`data/communities/${encodeURIComponent(id)}/bot-accounts`),
        api(`data/communities/${encodeURIComponent(id)}/bot-runtime/status`)
      ]);
      if (!alive() || serial !== sequence || select.value !== id) return;
      botPanel.replaceChildren();
      const accounts = results[0].status === 'fulfilled' && Array.isArray(results[0].value) ? results[0].value : null;
      const states = results[1].status === 'fulfilled' && Array.isArray(results[1].value) ? results[1].value : null;
      if (accounts === null) return showError(botPanel, 'Список ботов недоступен для этого сообщества.');
      if (states === null) botPanel.append(node('p', 'notice', 'Недоступны данные Bot Runtime: статус подключения не подтверждён.'));
      const runtime = new Map((states ?? []).map(item => [item.accountId, item]));
      const active = accounts.filter(b => b.isActive).length;
      const ready = states === null ? null : accounts.filter(b => b.isActive && runtime.get(b.id)?.runtime?.status === 'running' && !runtime.get(b.id)?.runtime?.stale).length;
      const indicators = node('div', 'summary-strip');
      for (const [label, number] of [['Всего ботов', accounts.length], ['Включено', active], ['Подключено', ready ?? 'Неизвестно']]) {
        const box = node('div', 'summary-item'); box.append(node('span', 'muted', label), node('strong', '', number)); indicators.append(box);
      }
      botPanel.append(indicators);
      mountExplorer(botPanel, accounts.map(account => ({
        label: whenEmpty(account.username, account.externalId ?? account.provider),
        search: `${account.username ?? ''} ${account.externalId ?? ''} ${account.provider ?? ''} ${runtimeLabel(account, runtime.get(account.id))}`,
        facets: { provider: account.provider, enabled: account.isActive ? 'on' : 'off' },
        render: () => { const line = node('div', 'list-row');
          line.append(node('span', '', `${whenEmpty(account.username, account.externalId)} · ${account.provider}`), chip(runtimeLabel(account, runtime.get(account.id)), !!account.isActive && runtime.get(account.id)?.runtime?.status === 'running' && !runtime.get(account.id)?.runtime?.stale)); return line; }
      })), { key: `dashboard:${id}`, placeholder: 'Найти бота', pageSize: 5,
        facets: [{key:'provider',label:'Все платформы',options:[['telegram','Telegram'],['vk','VK'],['discord','Discord']]},
                 {key:'enabled',label:'Любое состояние',options:[['on','Включены'],['off','Выключены']]}],
        refresh: load, empty: 'В сообществе нет ботов.' });
      botPanel.append(button('Управлять ботами', () => { communityId = id; navigate('bots'); }, 'btn outline compact'));
    };
    select.addEventListener('change', load); await load();
  } else chooser.append(node('p', 'muted', communities ? 'Доступных сообществ пока нет.' : 'Список сообществ недоступен.'));
  if (health?.checks && typeof health.checks === 'object') {
    const checks = card('Готовность сервисов');
    for (const [name, record] of Object.entries(health.checks)) {
      const line = node('div', 'list-row'); line.append(node('span', '', name), chip(record?.status ?? 'unknown', record?.status === 'ok')); checks.append(line);
    }
    body.append(checks);
  }
  const incidentCard = card('Последние инциденты'); body.append(incidentCard);
  if (!Array.isArray(incidents)) incidentCard.append(node('p', 'muted', 'История инцидентов недоступна с текущими правами.'));
  else {
    mountExplorer(incidentCard, incidents.map(entry => ({
      label: `${entry.code ?? ''}`,
      search: `${entry.code ?? ''} ${entry.status ?? ''} ${entry.severity ?? ''}`,
      facets: { severity: String(entry.severity ?? '') },
      render: () => { const line = node('div', 'list-row'); line.append(node('span', '', `${whenEmpty(entry.code)} · ${whenEmpty(entry.severity)}`), node('span', 'muted', whenEmpty(entry.status))); return line; }
    })), { key:'overview-incidents', placeholder:'Поиск инцидента', pageSize:5,
      facets:[{key:'severity', label:'Все уровни', options:[['critical','Critical'],['high','High'],['warning','Warning'],['info','Info']]}],
      empty:'Зарегистрированных инцидентов нет.' });
    incidentCard.append(button('Открыть диагностику', () => navigate('diagnostics'), 'btn outline compact'));
  }
}
async function mutateCommunity(path, method, payload) {
  // The token is bound to the current refresh session and can rotate between actions.
  const current = await api('session');
  return api(`communities/${path}`, { method, csrf: current.csrfToken, body: JSON.stringify(payload) });
}
function communityInput(name, value, maxLength, required = true) {
  const input = node('input'); input.name = name; input.value = value ?? '';
  input.maxLength = maxLength; input.required = required;
  input.autocomplete = 'off'; return input;
}
function communityLanguage(value) {
  const input = communityInput('language', value ?? 'ru', 12);
  input.pattern = '[A-Za-z]{2}(-[A-Za-z0-9]{2,8})?';
  return input;
}
function readableCommunityUser(item) {
  return whenEmpty(item.displayName, item.username ?? item.externalId ?? item.id);
}
async function renderCommunities(target, alive) {
  target.replaceChildren();
  target.append(heading('Управление сообществами', 'Создание, изменение и просмотр ресурсов в пределах предоставленных полномочий.'));
  const root = node('div', 'stack'); target.append(root); loading(root);
  let communities;
  try { communities = await api('data/communities'); }
  catch (reason) { if (alive()) { root.replaceChildren(); showError(root, reason.message); } return; }
  if (!alive()) return;
  if (!Array.isArray(communities)) { root.replaceChildren(); showError(root, 'Некорректный ответ API.'); return; }
  root.replaceChildren();
  const scopes = session.principal?.scopes ?? session.account?.scopes ?? [];
  const mayWrite = scopes.includes('*') || scopes.includes('communities:write');
  const mayCreate = mayWrite && (scopes.includes('*') || scopes.includes('platform:global')) && !scopes.some(scope => scope.startsWith('community:'));

  if (mayCreate) {
    const add = card('Создать сообщество');
    const form = node('form', 'community-form');
    const title = communityInput('title', '', 120); title.minLength = 2;
    const slug = communityInput('slug', '', 64); slug.minLength = 2; slug.pattern = '[a-z0-9][a-z0-9-]*[a-z0-9]';
    const language = communityLanguage('ru');
    const status = node('p', 'form-error'); status.setAttribute('role','status');
    const submit = node('button', 'btn primary', 'Создать'); submit.type = 'submit';
    form.append(formRow('Название', title), formRow('Slug (латиница, цифры и дефисы)', slug), formRow('Язык', language), status, submit);
    form.addEventListener('submit', async event => {
      event.preventDefault(); status.textContent = ''; submit.disabled = true;
      try {
        const created = await mutateCommunity('', 'POST', {slug: slug.value.trim(), title: title.value.trim(), language: language.value.trim()});
        if (!created?.id) throw new Error('API не вернул идентификатор сообщества');
        communityId = created.id;
        if (alive()) await renderCommunities(target, alive);
      } catch (reason) { if (alive()) status.textContent = reason.message; }
      finally { submit.disabled = false; }
    });
    add.append(form); root.append(add);
  }
  if (!communities.length) { root.append(node('p', 'notice', 'У вас пока нет доступных сообществ.')); return; }
  if (!communities.some(item => item.id === communityId)) communityId = communities[0].id;
  const choose = card('Выберите сообщество');
  const controls = node('div', 'community-actions');
  const select = formSelect(communities.map(item => [item.id, `${whenEmpty(item.title, item.slug)} · ${item.slug}`]));
  select.setAttribute('aria-label', 'Сообщество'); select.value = communityId;
  controls.append(select, button('Обновить', () => renderCommunities(target, alive), 'btn outline compact'));
  choose.append(controls); root.append(choose);
  const directory = card('Каталог сообществ'); root.append(directory);
  mountExplorer(directory, communities.map(item => ({
    label: whenEmpty(item.title, item.slug), search: `${item.title ?? ''} ${item.slug ?? ''} ${item.language ?? ''}`,
    render: () => { const line = node('div', 'list-row');
      line.append(node('span', '', `${whenEmpty(item.title, item.slug)} · ${item.slug}`),
        button('Выбрать', () => { select.value = item.id; select.dispatchEvent(new Event('change')); }, 'btn outline compact'));
      return line; }
  })), {key:'community-directory',placeholder:'Поиск сообщества по названию или slug',pageSize:8});

  const edit = card('Редактировать сообщество');
  const form = node('form', 'community-form');
  const title = communityInput('title', '', 120); title.minLength = 2;
  const slug = communityInput('slug', '', 64); slug.minLength = 2; slug.pattern = '[a-z0-9][a-z0-9-]*[a-z0-9]';
  const language = communityLanguage('ru');
  const status = node('p', 'form-error'); status.setAttribute('role', 'status');
  const submit = node('button', 'btn primary', 'Сохранить изменения'); submit.type = 'submit';
  form.append(formRow('Название', title), formRow('Slug', slug), formRow('Язык', language), status, submit);
  if (!mayWrite) { for (const field of [title, slug, language]) field.disabled = true; submit.hidden = true; }
  edit.append(form); root.append(edit);

  const summary = card('Ресурсы сообщества'); root.append(summary);
  const linkedBots = card('Подключённые боты'); root.append(linkedBots);
  const members = card('Участники сообщества'); root.append(members);
  const settings = card('Настройки сообщества'); root.append(settings);
  let loadId = 0;
  async function loadSelected() {
    const id = select.value; communityId = id;
    for (const field of [title, slug, language]) field.disabled = true;
    submit.disabled = true;
    const serial = ++loadId;
    for (const panel of [summary, linkedBots, members, settings]) loading(panel);
    const paths = [
      `data/communities/${encodeURIComponent(id)}`,
      `data/communities/${encodeURIComponent(id)}/bot-accounts`,
      `data/communities/${encodeURIComponent(id)}/users`,
      `data/communities/${encodeURIComponent(id)}/settings`,
    ];
    const results = await Promise.allSettled(paths.map(path => api(path)));
    if (!alive() || serial !== loadId || select.value !== id) return;
    const [info, bots, people, prefs] = results.map(result => result.status === 'fulfilled' ? result.value : null);
    for (const panel of [summary, linkedBots, members, settings]) panel.replaceChildren();
    if (!info || info.id !== id) {
      for (const field of [title, slug, language]) field.disabled = true;
      submit.disabled = true;
      showError(summary, 'Доступ к сообществу отсутствует или данные не найдены.');
      return;
    }
    for (const field of [title, slug, language]) field.disabled = !mayWrite;
    submit.disabled = !mayWrite;
    title.value = info.title ?? ''; slug.value = info.slug ?? ''; language.value = info.language ?? 'ru';
    status.textContent = '';
    summary.append(node('h2', '', 'Информация'));
    const details = node('dl', 'details');
    for (const [label, value] of [['Название', info.title], ['Slug', info.slug], ['Язык', info.language], ['Создано', formatDate(info.createdAt)], ['Обновлено', formatDate(info.updatedAt)], ['ID', info.id]]) details.append(detail(label, value));
    summary.append(details);
    linkedBots.append(node('h2', '', 'Подключённые боты'));
    if (!Array.isArray(bots)) showError(linkedBots, 'Боты недоступны для просмотра (права или соединение).');
    else if (!bots.length) linkedBots.append(node('p', 'muted', 'Ботов пока нет.'));
    else for (const bot of bots) {
      const line = node('div', 'list-row');
      line.append(node('span', '', `${whenEmpty(bot.username, bot.externalId)} · ${bot.provider}`), chip(bot.isActive ? 'Включён' : 'Выключен', !!bot.isActive));
      linkedBots.append(line);
    }
    linkedBots.append(button('Управлять ботами', () => { communityId = id; navigate('bots'); }, 'btn outline compact'));
    members.append(node('h2', '', 'Участники'));
    if (!Array.isArray(people)) showError(members, 'Нет прав на просмотр участников или API недоступен.');
    else if (!people.length) members.append(node('p', 'muted', 'Участников нет.'));
    else {
      members.append(node('p', 'muted small-text', `Всего участников: ${people.length}`));
      mountExplorer(members, people.map(person => ({
        label: readableCommunityUser(person), search: `${readableCommunityUser(person)} ${person.provider ?? ''} ${person.externalId ?? ''}`,
        facets: { provider: person.provider },
        render: () => { const line = node('div', 'list-row');
          line.append(node('span', '', readableCommunityUser(person)), node('span', 'muted', whenEmpty(person.provider, '—'))); return line; }
      })), { key:`community-members:${id}`,placeholder:'Поиск участника', pageSize:10,
        facets:[{key:'provider',label:'Все платформы',options:[['telegram','Telegram'],['vk','VK'],['discord','Discord']]}] });
    }
    settings.append(node('h2', '', 'Настройки'));
    if (!Array.isArray(prefs)) showError(settings, 'Нет прав на просмотр настроек или API недоступен.');
    else if (!prefs.length) settings.append(node('p', 'muted', 'Настройки отсутствуют.'));
    else {
      settings.append(node('p', 'muted small-text', `Всего параметров: ${prefs.length}. Значения не показываются в общем обзоре.`));
      mountExplorer(settings, prefs.map(pref => ({ label: pref.key, search:pref.key,
        render: () => node('div', 'list-row', whenEmpty(pref.key))
      })), {key:`community-settings:${id}`,placeholder:'Поиск ключа настройки',pageSize:10});
    }
  }
  select.addEventListener('change', loadSelected);
  form.addEventListener('submit', async event => {
    event.preventDefault(); status.textContent = ''; submit.disabled = true;
    const id = select.value;
    const data = {slug: slug.value.trim(), title: title.value.trim(), language: language.value.trim()};
    try {
      const updated = await mutateCommunity(encodeURIComponent(id), 'PATCH', data);
      if (!updated || updated.id !== id) throw new Error('API вернул несоответствующее сообщество');
      if (alive() && select.value === id) await renderCommunities(target, alive);
    } catch (reason) { if (alive() && select.value === id) status.textContent = reason.message; }
    finally { submit.disabled = false; }
  });
  await loadSelected();
}
async function mutateBot(path, method, payload) {
  // Refresh-bound CSRF may rotate during this call; never cache the token.
  const current = await api('session');
  return api(`bots/${path}`, { method, csrf: current.csrfToken, body: JSON.stringify(payload) });
}
function formRow(label, input) {
  const wrapper = node('label', 'field'); wrapper.append(node('span', '', label), input); return wrapper;
}
function formSelect(options) {
  const select = node('select', 'select');
  for (const [value, text] of options) { const opt = node('option', '', text); opt.value = value; select.append(opt); }
  return select;
}
function runtimeLabel(account, status) {
  if (!account.isActive) return 'Выключен';
  if (!status?.runtime) return 'Ожидание запуска';
  if (status.runtime.stale) return 'Нет heartbeat';
  return `${whenEmpty(status.runtime.status)}${status.runtime.error ? ' · ошибка подключения' : ''}`;
}
async function renderBots(target, alive) {
  target.append(heading('Управление ботами', 'Подключение Telegram, VK и Discord, изменение настроек, ротация credentials и диагностика runtime.'));
  const root = node('div', 'stack'); target.append(root); loading(root);
  let communities;
  try { communities = await api('data/communities'); }
  catch (error) { if (alive()) { root.replaceChildren(); showError(root, error.message); } return; }
  if (!alive()) return;
  if (!Array.isArray(communities)) { root.replaceChildren(); showError(root, 'Некорректный список сообществ'); return; }
  root.replaceChildren();
  if (!communities.length) { root.append(node('p', 'notice', 'Нет доступных сообществ.')); return; }
  if (!communities.some(c => c.id === communityId)) communityId = communities[0].id;
  const selector = card('Сообщество');
  const communitySelect = formSelect(communities.map(c => [c.id, whenEmpty(c.title, c.slug)]));
  communitySelect.value = communityId;
  selector.append(communitySelect); root.append(selector);

  const add = card('Подключить нового бота');
  const form = node('form', 'bot-form');
  const provider = formSelect([['telegram','Telegram'],['vk','VK'],['discord','Discord']]); provider.name = 'provider';
  const mode = formSelect([['polling','Polling / Gateway'],['webhook','Webhook / Callback']]); mode.name = 'mode';
  const id = node('input'); id.name = 'externalId'; id.placeholder = 'Числовой ID сообщества VK'; id.maxLength = 120;
  const token = node('input'); token.name = 'token'; token.type = 'password'; token.autocomplete = 'new-password'; token.required = true; token.minLength = 8; token.maxLength = 2048;
  const providerField = formRow('Платформа', provider);
  const modeField = formRow('Режим подключения', mode);
  const idField = formRow('ID сообщества VK', id);
  function updateForm() { idField.hidden = provider.value !== 'vk'; mode.querySelector('option[value="webhook"]').disabled = provider.value === 'discord'; if (provider.value === 'discord') mode.value = 'polling'; }
  provider.addEventListener('change', updateForm); updateForm();
  const msg = node('p', 'form-error'); msg.setAttribute('role','status');
  const submit = node('button', 'btn primary', 'Проверить и подключить'); submit.type = 'submit';
  form.append(providerField, modeField, idField, formRow('Bot token (не сохраняется в браузере)', token),
    node('p', 'muted small-text', 'Проверка выполняется у провайдера. Новый бот создаётся выключенным; включите его после проверки настроек.'), msg, submit);
  add.append(form); root.append(add);
  const list = card('Подключённые боты'); root.append(list);
  const selectedCommunity = () => communitySelect.value;
  let fetchSerial = 0;
  async function loadBots() {
    const serial = ++fetchSerial; communityId = selectedCommunity();
    list.replaceChildren(node('h2', '', 'Подключённые боты'), node('p', 'muted', 'Загрузка…'));
    try {
      const [accounts, statuses] = await Promise.all([
        api(`data/communities/${encodeURIComponent(communityId)}/bot-accounts`),
        api(`data/communities/${encodeURIComponent(communityId)}/bot-runtime/status`).catch(() => null),
      ]);
      if (!alive() || serial !== fetchSerial || communityId !== selectedCommunity()) return;
      list.replaceChildren(); const title = node('div', 'section-heading'); title.append(node('h2', '', 'Подключённые боты'), button('Обновить состояние', loadBots, 'btn outline compact')); list.append(title);
      if (!Array.isArray(accounts)) return showError(list, 'Некорректный ответ API');
      if (statuses === null) list.append(node('p', 'notice', 'Состояние Bot Runtime недоступно для ваших прав или сервис не отвечает.'));
      if (!accounts.length) return list.append(node('p', 'muted', 'Ботов пока нет. Подключите первого выше.'));
      const byId = new Map((Array.isArray(statuses) ? statuses : []).map(x => [x.accountId, x]));
      mountExplorer(list, accounts.map(account => ({
        label: whenEmpty(account.username, account.externalId ?? account.provider),
        search: `${account.username ?? ''} ${account.externalId ?? ''} ${account.provider ?? ''} ${account.mode ?? ''} ${runtimeLabel(account, byId.get(account.id))}`,
        facets: { provider: account.provider, enabled: account.isActive ? 'on' : 'off' },
        render: () => {
        const line = node('section', 'bot-entry');
        const top = node('div', 'bot-heading'); const info = node('div', 'row-text');
        info.append(node('strong', '', whenEmpty(account.username, account.externalId ?? account.provider)), node('span', 'muted', `${account.provider} · ID: ${whenEmpty(account.externalId, '—')} · ${account.mode}`));
        const state = runtimeLabel(account, byId.get(account.id));
        top.append(info, chip(state, account.isActive && byId.get(account.id)?.runtime?.status === 'running' && !byId.get(account.id)?.runtime?.stale));
        line.append(top);
        const actions = node('div', 'bot-actions');
        const actionError = node('p', 'form-error'); actionError.setAttribute('role', 'status');
        const toggle = button(account.isActive ? 'Выключить' : 'Включить', async () => {
          actionError.textContent = ''; toggle.disabled = true;
          try { await mutateBot(`${communityId}/${account.id}/${account.isActive ? 'disable' : 'enable'}`, 'POST', {}); await loadBots(); }
          catch (error) { actionError.textContent = error.message; toggle.disabled = false; }
        }, account.isActive ? 'btn outline compact' : 'btn primary compact');
        const expand = node('details', 'bot-details'); expand.append(node('summary', '', 'Настройки и credentials'));
        const editor = node('form', 'bot-form compact-form');
        const editMode = formSelect([['polling','Polling / Gateway'],['webhook','Webhook / Callback']]); editMode.value = account.mode;
        if (account.provider === 'discord') editMode.querySelector('option[value="webhook"]').disabled = true;
        const username = node('input'); username.value = account.username ?? ''; username.maxLength = 120;
        const editError = node('p', 'form-error'); editError.setAttribute('role','status');
        const save = node('button', 'btn compact', 'Сохранить настройки'); save.type = 'submit';
        editor.append(formRow('Режим', editMode), formRow('Название', username), editError, save);
        editor.addEventListener('submit', async event => {
          event.preventDefault(); editError.textContent = ''; save.disabled = true;
          try { await mutateBot(`${communityId}/${account.id}`, 'PATCH', { mode: editMode.value, username: username.value }); await loadBots(); }
          catch (error) { editError.textContent = error.message; save.disabled = false; }
        });
        const rotate = node('form', 'bot-form compact-form');
        const newToken = node('input'); newToken.type = 'password'; newToken.required = true; newToken.minLength = 8; newToken.maxLength = 2048; newToken.autocomplete = 'new-password';
        const rotateError = node('p', 'form-error'); rotateError.setAttribute('role', 'status');
        const rotateButton = node('button', 'btn outline compact', 'Проверить и заменить токен'); rotateButton.type = 'submit';
        rotate.append(formRow('Новый bot token', newToken), node('p', 'muted small-text', 'Токен нового владельца не допускается. Смена credential приведёт к переподключению runtime.'), rotateError, rotateButton);
        rotate.addEventListener('submit', async event => {
          event.preventDefault(); rotateError.textContent = ''; rotateButton.disabled = true;
          try { await mutateBot(`${communityId}/${account.id}/credentials`, 'POST', { token: newToken.value }); newToken.value = ''; await loadBots(); }
          catch (error) { rotateError.textContent = error.message; rotateButton.disabled = false; }
        });
        expand.append(editor, rotate);
        if (account.mode === 'webhook') {
          const webhookInfo = node('div', 'muted small-text', 'Webhook URL загружается из Bot Runtime.'); expand.append(webhookInfo);
          api(`data/communities/${encodeURIComponent(communityId)}/bot-runtime/accounts/${encodeURIComponent(account.id)}/webhook-url`)
            .then(info => { if (alive()) webhookInfo.textContent = `Webhook URL: ${whenEmpty(info?.url, '—')}`; })
            .catch(() => { if (alive()) webhookInfo.textContent = 'Webhook URL недоступен'; });
        }
        actions.append(toggle, expand); line.append(actions, actionError); return line;
        }
      })), { key: `bots:${communityId}`, placeholder: 'Поиск по имени, ID и режиму', pageSize: 10,
        facets: [{key:'provider',label:'Все платформы',options:[['telegram','Telegram'],['vk','VK'],['discord','Discord']]},
                 {key:'enabled',label:'Все состояния',options:[['on','Включены'],['off','Выключены']]}],
        refresh: loadBots });
    } catch (error) { if (alive() && serial === fetchSerial) { list.replaceChildren(node('h2', '', 'Подключённые боты')); showError(list, error.message); } }
  }
  communitySelect.addEventListener('change', loadBots);
  form.addEventListener('submit', async event => {
    event.preventDefault(); msg.textContent = ''; submit.disabled = true;
    const payload = { provider: provider.value, mode: mode.value, token: token.value, ...(provider.value === 'vk' ? { externalId: id.value.trim() } : {}) };
    try { await mutateBot(`${selectedCommunity()}/connect`, 'POST', payload); token.value = ''; msg.textContent = 'Токен проверен, бот создан выключенным.'; await loadBots(); }
    catch (error) { msg.textContent = error.message; } finally { token.value = ''; submit.disabled = false; }
  });
  await loadBots();
}
async function renderSessions(target, alive) {
  target.replaceChildren();
  target.append(heading('Сеансы', 'Реальные административные сессии из Auth API.'));
  const body = card('Активные и завершённые сессии'); target.append(body); loading(body);
  try {
    const sessions = await api('data/sessions');
    if (!alive()) return;
    body.replaceChildren(node('h2', '', 'Сеансы'));
    if (!Array.isArray(sessions)) return showError(body, 'Некорректный ответ API.');
    if (!sessions.length) return body.append(node('p', 'muted', 'Список пуст.'));
    mountExplorer(body, sessions.map(item => ({
      label: whenEmpty(item.userAgent, item.id),
      search: `${item.userAgent ?? ''} ${item.ip ?? ''} ${item.accountId ?? ''} ${item.createdAt ?? ''}`,
      facets: { state: item.revokedAt ? 'revoked' : new Date(item.expiresAt).getTime() > Date.now() ? 'active' : 'expired' },
      render: () => {
      const line = node('div', 'list-row'); const desc = node('div', 'row-text');
      desc.append(node('strong', '', whenEmpty(item.userAgent, 'Неизвестный клиент')), node('span', 'muted', `Создан: ${formatDate(item.createdAt)} · IP: ${whenEmpty(item.ip, '—')}`));
      const active = !item.revokedAt && new Date(item.expiresAt).getTime() > Date.now();
      line.append(desc, chip(item.revokedAt ? 'Отозван' : active ? 'Активен' : 'Истёк', active));
      if (active) line.append(button('Отозвать', async () => {
        if (!window.confirm('Отозвать эту административную сессию?')) return;
        try { await mutateIdentity(`sessions/${item.id}/revoke`, 'POST', {}); if (alive()) renderSessions(target, alive); }
        catch (error) { window.alert(error.message); }
      }, 'btn outline compact'));
      return line;
      }
    })), {key:'sessions',placeholder:'Поиск по IP или клиенту',pageSize:10,
      facets:[{key:'state',label:'Все сеансы',options:[['active','Активные'],['expired','Истекшие'],['revoked','Отозванные']]}],
      refresh: () => renderSessions(target, alive)});
  } catch (reason) { if (alive()) { body.replaceChildren(node('h2', '', 'Сеансы')); showError(body, reason.message); } }
}
function renderProfile(target) {
  const account = session.account ?? {};
  target.append(heading('Профиль', 'Параметры вашей административной учётной записи.'));
  const info = card('Учётная запись'); const list = node('dl', 'details');
  for (const [label, value] of [['Email', account.email], ['Имя', account.displayName], ['Двухфакторная аутентификация', account.twoFactorEnabled ? 'Включена' : 'Не включена'], ['Последний вход', formatDate(account.lastLoginAt)], ['Статус', account.isActive ? 'Активен' : 'Неактивен']]) list.append(detail(label, value));
  info.append(list); target.append(info);
  const scopes = card('Выданные полномочия'); const items = node('div', 'chips');
  for (const permission of session.principal?.scopes ?? account.scopes ?? []) items.append(chip(permission));
  scopes.append(items); target.append(scopes);
}
async function init() {
  try { session = await api('session'); }
  catch { session = null; }
  if (session) { const route = currentRoute(); if (location.pathname === '/console/' || location.pathname === '/console/login') window.history.replaceState(null, '', `${base}/overview`); renderShell(route === 'overview' ? currentRoute() : route); }
  else renderLogin();
}
window.addEventListener('popstate', () => session ? renderShell(currentRoute()) : renderLogin());
init();



// Users & Permissions (1.1.1): all data and mutations come from the existing
// community User/Role APIs and the administrative account API, not local fixtures.
async function mutateIdentity(path, method, data = {}) {
  const current = await api('session');
  return api(`${path.startsWith('sessions/') ? '' : 'identity/'}${path}`, {
    method, csrf: current.csrfToken, ...(method === 'DELETE' ? {} : { body: JSON.stringify(data) }),
  });
}
function permitted(scope) {
  const scopes = session?.principal?.scopes ?? session?.account?.scopes ?? [];
  return scopes.includes('*') || scopes.includes(scope);
}
function fieldInput(value = '', max = 120, required = false) {
  const input = node('input'); input.value = value; input.maxLength = max; input.required = required;
  return input;
}
function scopesFrom(value) {
  return String(value).split(/[\s,]+/).map(x => x.trim()).filter(Boolean);
}
function scopeEditor(scopes = []) {
  const input = node('textarea', 'scope-editor'); input.value = scopes.join('\n'); input.rows = 4;
  input.spellcheck = false; input.setAttribute('aria-label', 'Scopes (один на строку)');
  return input;
}
function errorMessage(parent) {
  const message = node('p', 'form-error'); message.setAttribute('role','status'); parent.append(message); return message;
}
function submitAction(form, btn, message, action) {
  form.addEventListener('submit', async event => {
    event.preventDefault(); message.textContent = ''; btn.disabled = true;
    try { await action(); }
    catch (error) { message.textContent = error.message; }
    finally { btn.disabled = false; }
  });
}
async function chooseCommunity(target, alive, onChange) {
  const communities = await api('data/communities');
  if (!alive()) return null;
  if (!Array.isArray(communities)) throw new Error('Некорректный список сообществ');
  if (!communities.length) { target.append(node('p', 'notice', 'Нет доступных сообществ.')); return null; }
  if (!communities.some(c => c.id === communityId)) communityId = communities[0].id;
  const select = formSelect(communities.map(c => [c.id, `${whenEmpty(c.title,c.slug)} · ${c.slug}`]));
  select.value = communityId; select.setAttribute('aria-label','Выберите сообщество');
  select.addEventListener('change', () => { communityId = select.value; onChange(); });
  const box = card('Сообщество'); box.append(formRow('Контекст сообщества',select)); target.append(box);
  return select;
}
async function renderUsers(target, alive) {
  target.replaceChildren(heading('Пользователи', 'Участники Telegram, VK и Discord, назначения ролей и права сообщества.'));
  const root = node('div', 'stack'); target.append(root);
  try {
    const select = await chooseCommunity(root, alive, () => renderUsers(target,alive));
    if (!select || !alive()) return;
    const c = select.value;
    const [users, roles] = await Promise.all([
      api(`data/communities/${c}/users`), api(`data/communities/${c}/roles`).catch(() => null),
    ]);
    if (!alive() || communityId !== c) return;
    if (!Array.isArray(users)) throw new Error('Некорректный список пользователей');
    const canWrite = permitted('users:write');
    if (canWrite) {
      const add = card('Добавить участника'); const form = node('form','identity-form');
      const provider = formSelect([['telegram','Telegram'],['vk','VK'],['discord','Discord']]);
      const externalId = fieldInput('',120,true), username = fieldInput('',120), displayName = fieldInput('',160);
      const locale = fieldInput('ru',12,true);
      const submit = node('button','btn primary','Создать пользователя'); submit.type = 'submit';
      form.append(formRow('Провайдер',provider), formRow('External ID',externalId),formRow('Username',username),formRow('Отображаемое имя',displayName),formRow('Язык',locale));
      const status = errorMessage(form); form.append(submit); add.append(form); root.append(add);
      submitAction(form,submit,status,async () => {
        await mutateIdentity(`communities/${c}/users`,'POST',{ provider:provider.value,externalId:externalId.value, ...(username.value?{username:username.value}:{}), ...(displayName.value?{displayName:displayName.value}:{}),locale:locale.value });
        if (alive()) renderUsers(target,alive);
      });
    }
    const list = card(`Участники (${users.length})`); root.append(list);
    if (!users.length) list.append(node('p','muted','В сообществе нет участников.'));
    mountExplorer(list, users.map(user => ({
      label: readableCommunityUser(user),
      search: `${readableCommunityUser(user)} ${user.provider ?? ''} ${user.externalId ?? ''} ${user.locale ?? ''}`,
      facets: { provider: user.provider },
      render: () => {
      const row = node('details','identity-entry'); row.append(node('summary','',`${readableCommunityUser(user)} · ${user.provider} · ${user.externalId}`));
      const content = node('div','identity-details'); const form = node('form','identity-form');
      const username = fieldInput(user.username ?? '',120), displayName = fieldInput(user.displayName ?? '',160), locale = fieldInput(user.locale ?? 'ru',12);
      const save = node('button','btn compact','Сохранить профиль');save.type = 'submit';
      form.append(formRow('Username',username),formRow('Имя',displayName),formRow('Язык',locale));
      const status = errorMessage(form);if (canWrite) form.append(save);
      else for(const input of [username,displayName,locale]) input.disabled = true;
      if (canWrite) submitAction(form,save,status,async()=>{await mutateIdentity(`communities/${c}/users/${user.id}`,'PATCH',{username:username.value,displayName:displayName.value,locale:locale.value});if(alive()) renderUsers(target,alive);});
      content.append(form);
      const grants = card('Назначенные роли');
      const memberships = Array.isArray(user.roles) ? user.roles : [];
      for (const assignment of memberships) {
        const role = assignment.role ?? {};
        const line = node('div','list-row');line.append(node('span','',whenEmpty(role.title,role.code??assignment.roleId)));
        if (canWrite) line.append(button('Снять',async()=>{
          if (!window.confirm(`Снять роль ${role.code ?? ''}?`)) return;
          try { await mutateIdentity(`communities/${c}/users/${user.id}/roles/${assignment.roleId}`,'DELETE'); if (alive()) renderUsers(target,alive); }
          catch(error){window.alert(error.message);}
        },'btn outline compact'));
        grants.append(line);
      }
      if (canWrite && Array.isArray(roles) && roles.length) {
        const form = node('form','identity-form');const selectRole = formSelect(roles.map(role => [role.id,`${role.title} (${role.code})`]));
        const assign = node('button','btn compact','Назначить роль');assign.type='submit';
        form.append(formRow('Роль',selectRole));const status=errorMessage(form);form.append(assign);
        submitAction(form,assign,status,async()=>{await mutateIdentity(`communities/${c}/users/${user.id}/roles`,'POST',{roleId:selectRole.value});if(alive())renderUsers(target,alive);});
        grants.append(form);
      }
      content.append(grants);row.append(content);return row;
      }
    })), { key:`users:${c}`,placeholder:'Поиск участника по имени или ID',pageSize:10,
      facets:[{key:'provider',label:'Все платформы',options:[['telegram','Telegram'],['vk','VK'],['discord','Discord']]}] });
  } catch(error){if(alive())showError(root,error.message);}
}
async function renderRoles(target,alive) {
  target.replaceChildren(heading('Роли сообщества','Создание ролей и назначение разрешений, не превышающих полномочия оператора.'));
  const root=node('div','stack');target.append(root);
  try {
    const select=await chooseCommunity(root,alive,()=>renderRoles(target,alive));
    if(!select || !alive())return;
    const c=select.value;
    const [roles,permissions]=await Promise.all([api(`data/communities/${c}/roles`),api(`data/communities/${c}/roles/permissions`)]);
    if(!alive() || communityId!==c)return;
    if(!Array.isArray(roles)||!Array.isArray(permissions))throw new Error('Ошибка получения ролей или разрешений');
    const canWrite=permitted('roles:write');
    const forbiddenPrefixes = ['auth:','secrets:','security:','security_audit:','system:','audit:',
      'config:','deployment:','release_gates:','release_candidate:','integration_tests:',
      'import_export:','backups:','observability:','contracts:','docs:','updates:',
      'registry:','storage:','devtools:','communities:','extensions:','webhooks:',
      'outbox:','event_api:','scheduler:'];
    const principalScopes = session.principal?.scopes ?? [];
    const allowedScopes = permissions.filter(p=>typeof p.scope==='string' &&
      p.scope !== '*' && p.scope !== 'platform:global' && !p.scope.startsWith('community:') &&
      !forbiddenPrefixes.some(prefix=>p.scope.startsWith(prefix)) &&
      (principalScopes.includes('*') || principalScopes.includes(p.scope)));
    function scopePicker(initial = []) {
      const select = node('select','scope-multi'); select.multiple=true;select.size=Math.min(10,Math.max(3,allowedScopes.length));
      for (const permission of allowedScopes) {
        const option=node('option','',permission.scope);option.value=permission.scope;option.selected=initial.includes(permission.scope);select.append(option);
      }
      return select;
    }
    const selectedScopes = select => Array.from(select.selectedOptions).map(option=>option.value);
    if(canWrite){
      const add=card('Создать роль');const form=node('form','identity-form');
      const code=fieldInput('',80,true),title=fieldInput('',120,true),priority=fieldInput('100',5,true);priority.type='number';priority.min='0';priority.max='10000';
      const picker=scopePicker();const submit=node('button','btn primary','Создать роль');submit.type='submit';
      form.append(formRow('Код',code),formRow('Название',title),formRow('Приоритет',priority),formRow('Разрешения (Ctrl/Shift для нескольких)',picker));
      const status=errorMessage(form);form.append(submit);add.append(form);root.append(add);
      submitAction(form,submit,status,async()=>{await mutateIdentity(`communities/${c}/roles`,'POST',{code:code.value.trim(),title:title.value.trim(),priority:Number(priority.value),scopes:selectedScopes(picker)});if(alive())renderRoles(target,alive);});
    }
    const list=card(`Роли (${roles.length})`);root.append(list);
    mountExplorer(list, roles.map(role => ({
      label: whenEmpty(role.title, role.code),
      search: `${role.title ?? ''} ${role.code ?? ''} ${(role.permissions ?? []).map(item => item.permission?.scope ?? '').join(' ')}`,
      render: () => {
      const row=node('details','identity-entry');row.append(node('summary','',`${role.title} · ${role.code}`));
      const form=node('form','identity-form');
      const currentScopes=Array.isArray(role.permissions)?role.permissions.map(x=>x.permission?.scope).filter(Boolean):[];
      const picker=scopePicker(currentScopes);
      // Do not accidentally drop unknown permissions from a role through the UI.
      const unknown=currentScopes.filter(s=>!allowedScopes.some(p=>p.scope===s));
      form.append(node('p','muted small-text',`Приоритет: ${role.priority} · Пользователей: ${role.users?.length ?? 0}`),formRow('Разрешения',picker));
      if(unknown.length) form.append(node('p','notice',`Есть разрешения, которые нельзя редактировать здесь: ${unknown.join(', ')}`));
      const status=errorMessage(form);
      if(canWrite && !unknown.length){const submit=node('button','btn compact','Сохранить разрешения');submit.type='submit';form.append(submit);submitAction(form,submit,status,async()=>{await mutateIdentity(`communities/${c}/roles/${role.id}/permissions`,'PUT',{scopes:selectedScopes(picker)});if(alive())renderRoles(target,alive);});}
      else picker.disabled=true;
      row.append(form);return row;
      }
    })), { key:`roles:${c}`,placeholder:'Поиск роли или разрешения',pageSize:10,empty:'Ролей нет.' });
  }catch(error){if(alive())showError(root,error.message);}
}
async function renderAdmins(target,alive) {
  target.replaceChildren(heading('Администраторы','Отдельные учётные записи платформы. Изменения полномочий немедленно отзывают активные сеансы.'));
  const root=node('div','stack');target.append(root);
  if (!permitted('auth:accounts:manage') || (session.principal?.scopes ?? []).some(s=>s.startsWith('community:'))) {
    showError(root,'Недостаточно глобальных полномочий для управления администраторами.');return;
  }
  try {
    const accounts=await api('data/admin-accounts');if(!alive())return;
    if(!Array.isArray(accounts))throw new Error('Некорректный ответ API');
    const add=card('Создать администратора');const form=node('form','identity-form');
    const email=fieldInput('',320,true);email.type='email';email.autocomplete='off';
    const password=fieldInput('',512,true);password.type='password';password.minLength=10;password.autocomplete='new-password';
    const name=fieldInput('',120);const scopes=scopeEditor(['communities:read']);
    const submit=node('button','btn primary','Создать администратора');submit.type='submit';
    form.append(formRow('Email',email),formRow('Начальный пароль (не менее 10 символов)',password),formRow('Имя',name),formRow('Scopes (по одному на строку)',scopes));
    const status=errorMessage(form);form.append(submit);add.append(form);root.append(add);
    submitAction(form,submit,status,async()=>{
      await mutateIdentity('admin-accounts','POST',{email:email.value.toLowerCase(),password:password.value,scopes:scopesFrom(scopes.value),...(name.value?{displayName:name.value}:{})});
      password.value='';if(alive())renderAdmins(target,alive);
    });
    const list=card(`Администраторы (${accounts.length})`);root.append(list);
    mountExplorer(list, accounts.map(account => ({
      label: whenEmpty(account.displayName, account.email),
      search: `${account.displayName ?? ''} ${account.email ?? ''} ${(account.scopes ?? []).join(' ')}`,
      facets: { state: account.isActive ? 'active' : 'disabled' },
      render: () => {
      const row=node('details','identity-entry');row.append(node('summary','',`${account.displayName||account.email} · ${account.isActive?'Активен':'Отключён'}`));
      const editor=node('form','identity-form');const displayName=fieldInput(account.displayName??'',120);
      const roleScopes=scopeEditor(account.scopes ?? []);
      const active=formSelect([['true','Активен'],['false','Отключён']]);active.value=String(account.isActive);
      if(account.id===session.account?.id){active.disabled=true;roleScopes.disabled=true;}
      editor.append(formRow('Имя',displayName),formRow('Scopes',roleScopes),formRow('Статус',active));
      const status=errorMessage(editor);const submit=node('button','btn compact','Сохранить');submit.type='submit';editor.append(submit);
      submitAction(editor,submit,status,async()=>{
        const payload={displayName:displayName.value||null};
        if(account.id!==session.account?.id){payload.scopes=scopesFrom(roleScopes.value);payload.isActive=active.value==='true';}
        if(payload.isActive===false && !window.confirm(`Деактивировать администратора ${account.email}?`))return;
        await mutateIdentity(`admin-accounts/${account.id}`,'PATCH',payload);if(alive())renderAdmins(target,alive);
      });
      row.append(editor);return row;
      }
    })), { key:'administrators',placeholder:'Поиск по email, имени или scope',pageSize:10,
      facets:[{key:'state',label:'Все аккаунты',options:[['active','Активные'],['disabled','Отключённые']]}] });
  }catch(error){if(alive())showError(root,error.message);}
}


// Settings & Operations 1.1.1. All mutations use a CSRF-bound console route;
// the API's ScopedAuthGuard remains authoritative for tenant and permission checks.
async function mutateOperations(path, method, data = {}) {
  const current = await api('session');
  return api(`operations/${path}`, { method, csrf: current.csrfToken, body: JSON.stringify(data) });
}
function operationsTextArea(value, rows = 6) {
  const input = node('textarea', 'scope-editor'); input.value = value; input.rows = rows;
  input.spellcheck = false; return input;
}
function safeJson(value) {
  const json = JSON.stringify(value, null, 2);
  return json === undefined ? 'null' : json;
}
async function renderSettings(target, alive) {
  target.replaceChildren(heading('Настройки сообществ', 'Типизированные JSON-значения, история изменений и сохранение через серверный аудит.'));
  const root = node('div', 'stack'); target.append(root);
  try {
    const select = await chooseCommunity(root, alive, () => renderSettings(target, alive));
    if (!select || !alive()) return;
    const c = select.value;
    const entries = await api(`data/communities/${c}/settings`);
    if (!alive() || communityId !== c) return;
    if (!Array.isArray(entries)) throw new Error('Список настроек имеет неправильный формат');
    const canWrite = permitted('settings:write');
    if (canWrite) {
      const add = card('Создать или обновить настройку'); const form = node('form', 'operations-form');
      const key = fieldInput('', 160, true); key.pattern = '[A-Za-z0-9._:-]{2,160}';
      const json = operationsTextArea('null'); json.maxLength = 6500; json.required = true;
      const reason = fieldInput('', 400); const submit = node('button', 'btn primary', 'Сохранить JSON'); submit.type = 'submit';
      form.append(formRow('Ключ', key), formRow('JSON-значение', json), formRow('Причина изменения', reason));
      const status = errorMessage(form); form.append(submit); add.append(form); root.append(add);
      submitAction(form, submit, status, async () => {
        let value;
        try { value = JSON.parse(json.value); } catch { throw new Error('Неверный JSON: исправьте синтаксис'); }
        await mutateOperations(`communities/${c}/settings/${key.value.trim()}`, 'PUT', { value, reason: reason.value });
        if (alive()) renderSettings(target, alive);
      });
    }
    const list = card(`Параметры (${entries.length})`); root.append(list);
    if (!entries.length) list.append(node('p', 'muted', 'Параметров пока нет.'));
    mountExplorer(list, entries.filter(entry => typeof entry.key === 'string').map(entry => ({
      label: entry.key, search: entry.key,
      render: () => {
      const row = node('details', 'identity-entry'); row.append(node('summary', '', entry.key));
      const details = node('div', 'identity-details');
      const load = button('Загрузить значение и историю', async () => {
        load.disabled = true;
        try {
          const [current, history] = await Promise.all([
            api(`data/communities/${c}/settings/${entry.key}`),
            api(`data/communities/${c}/settings/${entry.key}/history`),
          ]);
          if (!alive() || communityId !== c) return;
          details.replaceChildren();
          const shown = card('Текущее значение');
          const json = operationsTextArea(safeJson(current.value)); json.maxLength = 6500;
          if (!canWrite) json.readOnly = true;
          shown.append(formRow('JSON', json));
          if (canWrite) {
            const form = node('form', 'operations-form'); const reason = fieldInput('', 400);
            const save = node('button', 'btn compact', 'Сохранить изменение'); save.type = 'submit';
            form.append(formRow('Причина', reason)); const status = errorMessage(form); form.append(save);
            submitAction(form, save, status, async () => {
              let value; try { value = JSON.parse(json.value); } catch { throw new Error('Неверный JSON'); }
              await mutateOperations(`communities/${c}/settings/${entry.key}`, 'PUT', {value, reason:reason.value});
              if (alive()) renderSettings(target, alive);
            });
            shown.append(form);
          }
          details.append(shown);
          const revisions = card('История операций');
          if (!Array.isArray(history) || !history.length) revisions.append(node('p','muted','Записей нет.'));
          else for (const record of history) {
            const line = node('div','list-row');
            line.append(node('span','',`${formatDate(record.createdAt)} · ${record.actorId ?? '—'}`),node('span','muted',whenEmpty(record.reason,'Без комментария')));
            revisions.append(line);
          }
          details.append(revisions);
        } catch (error) { details.replaceChildren(); showError(details, error.message); }
        finally { load.disabled = false; }
      }, 'btn outline compact');
      details.append(load); row.append(details); return row;
      }
    })), {key:`settings:${c}`,placeholder:'Поиск ключа параметра',pageSize:10,empty:'Параметров пока нет.'});
  } catch (error) { if (alive()) showError(root, error.message); }
}
async function renderSecrets(target, alive) {
  target.replaceChildren(heading('Секреты', 'Хранение и ротация credentials. Значения существующих секретов нельзя прочитать через эту панель.'));
  const root = node('div', 'stack'); target.append(root);
  if (!permitted('secrets:read') && !permitted('secrets:write')) {
    showError(root, 'Нет полномочий для просмотра и управления секретами.'); return;
  }
  try {
    const entries = await api('data/secrets'); if (!alive()) return;
    if (!Array.isArray(entries)) throw new Error('Неверный формат списка секретов');
    const canWrite = permitted('secrets:write');
    if (canWrite) {
      const create = card('Создать секрет'); const form = node('form', 'operations-form');
      const key = fieldInput('', 160, true); key.pattern = '[A-Za-z0-9._:-]{2,160}';
      const value = fieldInput('', 4096, true); value.type = 'password'; value.autocomplete = 'new-password';
      const description = fieldInput('', 500); const reason = fieldInput('', 500);
      const save = node('button', 'btn primary', 'Сохранить секрет'); save.type = 'submit';
      form.append(formRow('Ключ',key), formRow('Значение (не отображается после сохранения)',value), formRow('Описание',description), formRow('Причина',reason));
      const status = errorMessage(form); form.append(save); create.append(form); root.append(create);
      submitAction(form,save,status,async()=>{
        if (entries.some(item => item.key === key.value.trim())) throw new Error('Такой секрет уже существует: используйте ротацию');
        try { await mutateOperations('secrets','POST',{key:key.value.trim(), value:value.value, description:description.value, reason:reason.value}); }
        finally { value.value = ''; }
        if (alive()) renderSecrets(target, alive);
      });
    }
    const list = card(`Сохранённые секреты (${entries.length})`); root.append(list);
    if (!entries.length) list.append(node('p','muted','Секретов нет.'));
    mountExplorer(list, entries.map(secret => ({
      label: secret.key, search: `${secret.key ?? ''} ${secret.description ?? ''}`,
      render: () => {
      const row = node('details','identity-entry'); row.append(node('summary','',`${secret.key} · версия ${secret.version}`));
      const content = node('div','identity-details');
      content.append(node('p','muted',whenEmpty(secret.description,'Без описания')),node('p','small-text muted',`Изменён: ${formatDate(secret.updatedAt)}`));
      if (canWrite) {
        const form = node('form','operations-form');const value = fieldInput('',4096,true);value.type='password';value.autocomplete='new-password';
        const reason = fieldInput('',500);const save=node('button','btn compact','Ротировать секрет');save.type='submit';
        form.append(formRow('Новое значение',value),formRow('Причина ротации',reason));
        const status=errorMessage(form);form.append(save);
        submitAction(form,save,status,async()=>{
          if (!window.confirm(`Заменить секрет ${secret.key}? Предыдущее значение больше не будет использоваться.`)) return;
          try { await mutateOperations(`secrets/${secret.key}/rotate`,'POST',{value:value.value,reason:reason.value}); }
          finally { value.value = ''; }
          if (alive()) renderSecrets(target,alive);
        });
        content.append(form);
      }
      const history=button('Показать историю версий', async()=>{
        history.disabled=true;
        try {
          const records=await api(`data/secrets/${secret.key}/history`);
          if(!alive())return;
          const panel=card('История ротаций');
          if(!Array.isArray(records)||!records.length)panel.append(node('p','muted','История пуста'));
          else for(const entry of records)panel.append(node('p','small-text',`Версия ${entry.version} · ${formatDate(entry.createdAt)} · ${whenEmpty(entry.reason,'Без причины')}`));
          content.append(panel);history.remove();
        }catch(error){showError(content,error.message);history.disabled=false;}
      },'btn outline compact');
      content.append(history);row.append(content);return row;
      }
    })), {key:'secrets',placeholder:'Поиск ключа или описания',pageSize:10,empty:'Секретов нет.'});
  } catch(error) {if(alive())showError(root,error.message);}
}
async function renderDiagnostics(target, alive) {
  target.replaceChildren(heading('Диагностика', 'Реальные проверки API, PostgreSQL, Redis, очередей и зарегистрированные инциденты.'));
  const root=node('div','stack');target.append(root);loading(root);
  const checks=await Promise.allSettled([
    api('data/health'),api('data/system/diagnostics'),api('data/observability/summary'),
    api('data/observability/incidents'),api('data/observability/probes'),api('data/audit')
  ]);
  if(!alive())return;
  root.replaceChildren();
  const names=['API Health','Сервисы','Сводка метрик','Инциденты','Проверки компонентов','Журнал безопасности'];
  for(let i=0;i<checks.length;i++) {
    const section=card(names[i]);root.append(section);
    if(checks[i].status==='rejected') {showError(section,checks[i].reason.message);continue;}
    const data=checks[i].value;
    if(i<=2) {
      if(!data || typeof data!=='object') {showError(section,'Некорректный ответ API');continue;}
      if(data.status)section.append(chip(data.status,data.status==='ok'));
      const rows=i===1 ? data.checks : i===0 ? data.checks : null;
      if(rows && typeof rows==='object')for(const [name,record] of Object.entries(rows)) {
        const line=node('div','list-row');line.append(node('strong','',name),node('span','muted',`${record?.status??'unknown'} · ${whenEmpty(record?.latencyMs,'—')} мс`));section.append(line);
      }
      if(i===2){
        section.append(node('p','muted',`Активные правила оповещений: ${data.activeAlertRules??'—'}`));
        if(data.generatedAt)section.append(node('p','small-text muted',`Обновлено: ${formatDate(data.generatedAt)}`));
      }
    } else if(Array.isArray(data)) {
      mountExplorer(section, data.map(entry => ({
        label: i===3 ? `${entry.code ?? ''}` : i===4 ? `${entry.code ?? ''}` : `${entry.action ?? ''}`,
        search: [entry.code,entry.type,entry.severity,entry.action,entry.resource,entry.status,entry.resourceId].filter(Boolean).join(' '),
        facets: { status: String(entry.status ?? ''), severity: String(entry.severity ?? '') },
        render: () => {
        const line=node('div','list-row');
        const title=i===3 ? `${entry.severity} · ${entry.code}` : i===4 ? `${entry.code} · ${entry.type}` : `${entry.action} · ${entry.resource}`;
        const subtitle=i===3 ? entry.status : i===4 ? entry.status : formatDate(entry.createdAt);
        line.append(node('span','',title),node('span','muted',whenEmpty(subtitle)));
        if(i===4 && permitted('observability:write')) line.append(button('Проверить',async()=>{
          try{await mutateOperations(`observability/probes/${entry.code}/run`,'POST',{});if(alive())renderDiagnostics(target,alive);}
          catch(error){window.alert(error.message);}
        },'btn outline compact'));
        return line;
        }
      })), {key:`diagnostics:${i}`,placeholder:'Поиск по журналу',pageSize:10,
        facets:i===3 ? [{key:'severity',label:'Все уровни',options:[['critical','Critical'],['high','High'],['warning','Warning'],['info','Info']]}] : [],
        empty:'Нет записей.'});
    } else showError(section,'Некорректный ответ API');
  }
  if(permitted('observability:write')) {
    const controls=card('Выполнить проверку состояния');
    controls.append(node('p','muted','Сбор метрик, проверка доступных probes и оценка alert rules с записью в audit log.'));
    controls.append(button('Запустить диагностику',async()=>{
      try{await mutateOperations('observability/collect','POST',{});if(alive())renderDiagnostics(target,alive);}
      catch(error){window.alert(error.message);}
    },'btn primary'));
    root.prepend(controls);
  }
}


// OpenAI Integration 1.1.1: one-shot Responses API calls only (persistent chats arrive in 1.1.2).
async function mutateAi(path, method, data = {}) {
  const current = await api('session');
  return api(`ai/${path}`, { method, csrf: current.csrfToken, body: JSON.stringify(data) });
}
async function renderAi(target, alive) {
  target.replaceChildren(heading('OpenAI API', 'Серверная интеграция Responses API. Промпты отправляются OpenAI и не записываются в журнал CajeerBots.'));
  const root = node('div', 'stack'); target.append(root);
  if (!permitted('ai:use')) { showError(root, 'Нет разрешения ai:use.'); return; }
  try {
    const [config, usage] = await Promise.all([api('data/ai/config'), api('data/ai/usage')]);
    if (!alive()) return;
    const status = card('Подключение');
    status.append(detail('Состояние', config.enabled ? 'API key настроен' : 'API key не настроен'),
      detail('Модель', config.model), detail('Источник ключа', config.credentialSource === 'encrypted_secret' ? 'Зашифрованный Secret' : config.credentialSource === 'environment' ? 'Переменная окружения' : 'Не настроено'));
    if (!config.enabled) status.append(node('p', 'notice', 'Добавьте секрет openai.api_key в разделе «Секреты», либо настройте OPENAI_API_KEY на API-сервере.'));
    root.append(status);
    if (permitted('ai:manage')) {
      const modelCard = card('Модель'); const form = node('form', 'operations-form');
      const selection = formSelect((config.allowedModels ?? []).map(name => [name, name])); selection.value = config.model;
      const submit = node('button', 'btn primary compact', 'Применить'); submit.type = 'submit';
      const output = node('p', 'form-error'); output.setAttribute('role','status');
      form.append(formRow('Разрешённая модель', selection), submit, output);
      form.addEventListener('submit', async e => { e.preventDefault(); submit.disabled = true; output.textContent = '';
        try { await mutateAi('config','PUT',{model:selection.value}); if (alive()) renderAi(target,alive); }
        catch(err) {output.textContent=err.message;} finally {submit.disabled=false;}
      });
      modelCard.append(form, node('p','muted small-text','Список моделей ограничен OPENAI_ALLOWED_MODELS на сервере.'));
      const testStatus = node('p','form-error'); testStatus.setAttribute('role','status');
      modelCard.append(button('Проверить API реальным запросом',async()=>{
        testStatus.textContent='Проверка…';
        try { const result=await mutateAi('test','POST',{}); if(alive())testStatus.textContent=`Ответ OpenAI: ${result.text} (${result.usage?.totalTokens ?? 0} токенов)`; }
        catch(err){ if(alive())testStatus.textContent=err.message; }
      },'btn outline compact'),testStatus);
      root.append(modelCard);
    }
    const usageCard = card('Использование за последние 30 дней');
    usageCard.append(detail('Запросов',usage.requests),detail('Успешных',usage.completed),detail('Входные токены',usage.tokens?.input),detail('Выходные токены',usage.tokens?.output));
    root.append(usageCard);
    const preview = card('Одноразовый запрос');
    const form = node('form','operations-form'); const input = operationsTextArea('',5);input.maxLength=8000;input.required=true;
    const submit = node('button','btn primary','Отправить OpenAI'); submit.type='submit';
    const result = node('pre','ai-response');result.setAttribute('aria-live','polite');
    const error = node('p','form-error');error.setAttribute('role','alert');
    form.append(formRow('Текст запроса',input),submit,error,result);
    form.addEventListener('submit',async e=>{
      e.preventDefault();submit.disabled=true;error.textContent='';result.textContent='Ожидание ответа…';
      try {const response=await mutateAi('responses','POST',{input:input.value,maxOutputTokens:512});
        if(alive())result.textContent=`${response.text}

Модель: ${response.model} · Токенов: ${response.usage?.totalTokens ?? 0}`;
      }catch(err){if(alive()){error.textContent=err.message;result.textContent='';}}
      finally{submit.disabled=false;}
    });
    preview.append(form);root.append(preview);
  } catch(error) {if(alive())showError(root,error.message);}
}
