const base = '/console';
const app = document.querySelector('#app');
const routes = Object.freeze({ overview: 'Обзор', communities: 'Сообщества', bots: 'Боты', sessions: 'Сеансы', profile: 'Профиль' });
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
function unauthorized() { session = null; window.history.replaceState(null, '', `${base}/login`); renderLogin(); }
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
  aside.append(nav, node('div', 'sidebar-foot', 'Версия 1.0.9'));
  const main = node('main', 'main');
  const top = node('header', 'topbar'); top.append(node('span', 'breadcrumb', `Консоль / ${routes[route]}`));
  top.append(node('span', 'identity', whenEmpty(session.account?.displayName, session.account?.email ?? 'Администратор')), button('Выйти', logout, 'btn outline compact'));
  main.append(top);
  const content = node('div', 'content'); main.append(content); shell.append(aside, main); app.append(shell);
  const requestId = ++requestCounter;
  const alive = () => requestId === requestCounter && session !== null;
  if (route === 'overview') renderOverview(content, alive);
  else if (route === 'communities') renderCommunities(content, alive);
  else if (route === 'bots') renderBots(content, alive);
  else if (route === 'sessions') renderSessions(content, alive);
  else renderProfile(content);
}
async function renderOverview(target, alive) {
  target.append(heading('Обзор платформы', 'Текущие данные подключённой инсталляции CajeerBots.'));
  const body = node('div', 'stack'); target.append(body); loading(body);
  const results = await Promise.allSettled([api('data/communities'), api('data/health'), api('data/system')]);
  if (!alive()) return;
  const communities = results[0].status === 'fulfilled' && Array.isArray(results[0].value) ? results[0].value : null;
  const health = results[1].status === 'fulfilled' ? results[1].value : null;
  const system = results[2].status === 'fulfilled' ? results[2].value : null;
  body.replaceChildren();
  const tiles = node('div', 'metrics');
  const stats = [['Сообщества', communities ? communities.length : 'Нет доступа'], ['Состояние API', health?.status === 'ok' ? 'Работает' : 'Недоступно'], ['Версия', system?.version ?? '—']];
  for (const [label, value] of stats) { const tile = card(); tile.classList.add('metric'); tile.append(node('span', 'muted', label), node('strong', '', value)); tiles.append(tile); }
  body.append(tiles);
  if (!communities) showError(body, 'Не удалось прочитать сообщества: проверьте permissions и соединение.');
  if (!health) showError(body, 'Health API не отвечает или сообщает об ошибке.');
  if (communities) {
    const section = card('Сообщества');
    if (!communities.length) section.append(node('p', 'muted', 'Доступных сообществ пока нет.'));
    for (const item of communities.slice(0, 8)) {
      const line = node('div', 'list-row'); line.append(node('span', '', whenEmpty(item.title, item.slug)));
      line.append(button('Открыть', () => { communityId = item.id; navigate('communities'); }, 'btn outline compact'));
      section.append(line);
    }
    body.append(section);
  }
  if (health?.checks) {
    const checks = card('Проверки готовности');
    for (const [name, record] of Object.entries(health.checks)) { const line = node('div', 'list-row'); line.append(node('span', '', name), chip(record.status ?? 'unknown', record.status === 'ok')); checks.append(line); }
    body.append(checks);
  }
}
async function renderCommunities(target, alive) {
  target.append(heading('Сообщества', 'Просмотр сообществ и подключённых ботов в рамках ваших прав.'));
  const body = node('div', 'stack'); target.append(body); loading(body);
  let communities;
  try { communities = await api('data/communities'); } catch (reason) { if (alive()) { body.replaceChildren(); showError(body, reason.message); } return; }
  if (!alive()) return;
  if (!Array.isArray(communities)) { body.replaceChildren(); showError(body, 'Некорректный ответ API.'); return; }
  body.replaceChildren();
  if (!communities.length) return body.append(node('p', 'notice', 'У вас нет доступных сообществ.'));
  if (!communities.some(item => item.id === communityId)) communityId = communities[0].id;
  const controls = card('Выберите сообщество');
  const select = node('select', 'select'); select.setAttribute('aria-label', 'Сообщество');
  for (const item of communities) { const option = node('option', '', whenEmpty(item.title, item.slug)); option.value = item.id; select.append(option); }
  select.value = communityId;
  controls.append(select); body.append(controls);
  const details = card('Подключённые боты'); body.append(details);
  async function loadBots() {
    communityId = select.value; details.replaceChildren(node('h2', '', 'Подключённые боты'), node('p', 'muted', 'Загрузка…'));
    try {
      const accounts = await api(`data/communities/${encodeURIComponent(communityId)}/bot-accounts`);
      if (!alive() || select.value !== communityId) return;
      details.replaceChildren(node('h2', '', 'Подключённые боты'));
      if (!Array.isArray(accounts)) return showError(details, 'Некорректный ответ API.');
      if (!accounts.length) return details.append(node('p', 'muted', 'В этом сообществе нет подключённых ботов.'));
      for (const bot of accounts) { const line = node('div', 'list-row'); const label = node('div', 'row-text'); label.append(node('strong', '', whenEmpty(bot.username, bot.externalId ?? bot.provider)), node('span', 'muted', whenEmpty(bot.provider))); line.append(label, chip(bot.isActive ? 'Включён' : 'Выключен', !!bot.isActive)); details.append(line); }
    } catch (reason) { if (alive()) { details.replaceChildren(node('h2', '', 'Подключённые боты')); showError(details, reason.message); } }
  }
  select.addEventListener('change', loadBots); await loadBots();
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
      for (const account of accounts) {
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
        actions.append(toggle, expand); line.append(actions, actionError); list.append(line);
      }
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
  target.append(heading('Сеансы', 'Реальные административные сессии из Auth API.'));
  const body = card('Активные и завершённые сессии'); target.append(body); loading(body);
  try {
    const sessions = await api('data/sessions');
    if (!alive()) return;
    body.replaceChildren(node('h2', '', 'Сеансы'));
    if (!Array.isArray(sessions)) return showError(body, 'Некорректный ответ API.');
    if (!sessions.length) return body.append(node('p', 'muted', 'Список пуст.'));
    for (const item of sessions) {
      const line = node('div', 'list-row'); const desc = node('div', 'row-text');
      desc.append(node('strong', '', whenEmpty(item.userAgent, 'Неизвестный клиент')), node('span', 'muted', `Создан: ${formatDate(item.createdAt)} · IP: ${whenEmpty(item.ip, '—')}`));
      line.append(desc, chip(item.revokedAt ? 'Отозван' : new Date(item.expiresAt).getTime() < Date.now() ? 'Истёк' : 'Активен', !item.revokedAt && new Date(item.expiresAt).getTime() > Date.now())); body.append(line);
    }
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
