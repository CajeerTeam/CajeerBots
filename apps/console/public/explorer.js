// Search, filtering and pagination for authenticated API result sets.
// This module never persists user data in browser storage or constructs HTML from API values.
export function normalizedText(value) {
  return String(value ?? '').normalize('NFKC').toLocaleLowerCase('ru').trim();
}

export function searchEntries(entries, { query = '', facets = {}, sort = 'default' } = {}) {
  const terms = normalizedText(query).slice(0, 160).split(/\s+/u).filter(Boolean);
  const matching = entries.filter(entry => {
    if (Object.entries(facets).some(([key, value]) => value && String(entry.facets?.[key] ?? '') !== value)) return false;
    const haystack = normalizedText(entry.search);
    return terms.every(term => haystack.includes(term));
  });
  if (sort === 'asc' || sort === 'desc') {
    const sign = sort === 'asc' ? 1 : -1;
    // Stable sort so records with the same label retain their server ordering.
    return matching.sort((a, b) => sign * normalizedText(a.label).localeCompare(normalizedText(b.label), 'ru'));
  }
  return matching;
}

export function paginateEntries(entries, page = 1, perPage = 10) {
  const size = Number.isInteger(perPage) && perPage >= 1 && perPage <= 100 ? perPage : 10;
  const pages = Math.max(1, Math.ceil(entries.length / size));
  const current = Math.min(pages, Math.max(1, Number.isInteger(page) ? page : 1));
  const offset = (current - 1) * size;
  return { rows: entries.slice(offset, offset + size), page: current, pages, total: entries.length, from: entries.length ? offset + 1 : 0, to: Math.min(offset + size, entries.length) };
}

const states = new Map();
export function clearExplorerState() { states.clear(); }

export function mountExplorer(host, entries, config) {
  if (!Array.isArray(entries) || entries.some(entry => typeof entry.render !== 'function')) throw new TypeError('Invalid explorer entries');
  const { key, placeholder = 'Поиск по списку', facets = [], pageSize = 10, empty = 'Нет записей.', refresh } = config;
  if (typeof key !== 'string' || key.length > 200) throw new TypeError('Explorer key required');
  const previous = states.get(key);
  const state = { query: previous?.query ?? '', selected: { ...(previous?.selected ?? {}) }, sort: previous?.sort ?? 'default', page: previous?.page ?? 1 };
  states.set(key, state);
  const element = (tag, cls, label) => { const el = document.createElement(tag); if (cls) el.className = cls; if (label !== undefined) el.textContent = label; return el; };
  const tools = element('div', 'explorer-tools');
  const search = element('input', 'explorer-search'); search.type = 'search'; search.placeholder = placeholder;
  search.autocomplete = 'off'; search.maxLength = 160; search.setAttribute('aria-label', placeholder); search.value = state.query;
  tools.append(search);
  const selects = new Map();
  for (const facet of facets) {
    const select = element('select', 'select explorer-select'); select.setAttribute('aria-label', facet.label);
    const options = [['', facet.label], ...facet.options];
    for (const [value, label] of options) { const opt = element('option', '', label); opt.value = value; select.append(opt); }
    if (options.some(([value]) => value === state.selected[facet.key])) select.value = state.selected[facet.key];
    else state.selected[facet.key] = '';
    selects.set(facet.key, select); tools.append(select);
  }
  const sort = element('select', 'select explorer-select'); sort.setAttribute('aria-label', 'Сортировка');
  for (const [value, label] of [['default', 'Порядок API'], ['asc', 'Название: А–Я'], ['desc', 'Название: Я–А']]) {
    const opt = element('option', '', label); opt.value = value; sort.append(opt);
  }
  sort.value = state.sort; tools.append(sort);
  if (refresh) {
    const update = element('button', 'btn outline compact', 'Обновить'); update.type = 'button';
    update.addEventListener('click', () => { update.disabled = true; Promise.resolve().then(refresh).catch(() => { summary.textContent = 'Не удалось обновить список. Повторите попытку.'; }).finally(() => { if (update.isConnected) update.disabled = false; }); });
    tools.append(update);
  }
  const summary = element('p', 'muted explorer-summary'); summary.setAttribute('role', 'status'); summary.setAttribute('aria-live', 'polite');
  const list = element('div', 'explorer-list'); const pagination = element('nav', 'explorer-pagination'); pagination.setAttribute('aria-label', 'Страницы списка');
  const draw = () => {
    const matching = searchEntries(entries, { query: state.query, facets: state.selected, sort: state.sort });
    const result = paginateEntries(matching, state.page, pageSize); state.page = result.page;
    summary.textContent = `Показано ${result.from}–${result.to} из ${result.total}` + (entries.length !== result.total ? ` (всего: ${entries.length})` : '');
    list.replaceChildren(); pagination.replaceChildren();
    if (!result.rows.length) list.append(element('p', 'muted explorer-empty', entries.length ? 'Ничего не найдено. Измените запрос или фильтры.' : empty));
    for (const entry of result.rows) list.append(entry.render());
    if (result.pages > 1) {
      const previousButton = element('button', 'btn outline compact', 'Назад'); previousButton.type = 'button'; previousButton.disabled = result.page === 1;
      previousButton.addEventListener('click', () => { state.page--; draw(); });
      const current = element('span', 'muted', `Страница ${result.page} из ${result.pages}`);
      const next = element('button', 'btn outline compact', 'Вперёд'); next.type = 'button'; next.disabled = result.page === result.pages;
      next.addEventListener('click', () => { state.page++; draw(); }); pagination.append(previousButton, current, next);
    }
  };
  search.addEventListener('input', () => { state.query = search.value; state.page = 1; draw(); });
  for (const [key, select] of selects) select.addEventListener('change', () => { state.selected[key] = select.value; state.page = 1; draw(); });
  sort.addEventListener('change', () => { state.sort = sort.value; state.page = 1; draw(); });
  host.append(tools, summary, list, pagination); draw();
  return { draw, state };
}
