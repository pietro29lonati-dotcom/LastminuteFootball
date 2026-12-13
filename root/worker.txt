/* LastminuteFootball - servizio intermedio (Cloudflare Worker)
 * Chiama football-data.org (calendario, risultati) e Highlightly (live, eventi, statistiche)
 * con cache condivisa, così tutti i visitatori usano le stesse risposte e le chiavi restano nascoste.
 *
 * Variabili da impostare nel pannello Cloudflare (Settings > Variables, tipo "Secret"):
 *   FD_KEY   = chiave di football-data.org
 *   HL_KEY   = chiave di Highlightly
 *   HL_KEY_2 (facoltativa, anche HL_KEY_3 ... HL_KEY_6) = altre chiavi di Highlightly: il Worker usa quella con piu' richieste rimaste
 *                e passa alla successiva se una e' esaurita. Vanno inserite come variabili SEGRETE nelle impostazioni del Worker, mai nel codice.
 * Facoltative:
 *   ALLOWED_ORIGIN = indirizzo del tuo sito, es. https://tuo-sito.it
 *   HL_BASE = indirizzo base di Highlightly se NON hai il "Football API" diretto:
 *             All Sports API  -> https://sports.highlightly.net/football
 *             Football API su RapidAPI -> https://football-highlights-api.p.rapidapi.com
 *   HL_HOST = solo per RapidAPI: football-highlights-api.p.rapidapi.com
 */
const FD = 'https://api.football-data.org/v4';
const SEASON = 2026;          // stagione 2026-27
const HL_LEAGUE = 115669;     // Serie A (Italia) su Highlightly
const LIVE_TTL = 10;          // secondi di cache per i risultati live (il Worker li allunga da solo se le chiamate rimaste alle API scarseggiano)

// Feed RSS delle notizie (controlla le condizioni d'uso di ciascuna testata).
// Per aggiungerne uno: { source: 'Nome testata', url: 'https://.../rss.xml' },
const NEWS_FEEDS = [
  { source: 'La Gazzetta dello Sport', url: 'https://www.gazzetta.it/dynamic-feed/rss/section/Calcio.xml' },
  { source: 'La Gazzetta dello Sport', url: 'https://www.gazzetta.it/dynamic-feed/rss/section/Calcio/Serie-A.xml' },
  { source: 'Calciomercato.com', url: 'https://feeds.footballco.com/calcio/feed/g8r5n1czq4mw7v2k' },
  { source: 'Gianluca Di Marzio', url: 'https://www.gianlucadimarzio.com/rss/?section=2' },
];

const tkey = (n) => {
  const STOP = new Set(['fc','ac','as','ss','ssc','us','acf','cfc','calcio','hellas','afc','1907','1909','1913','1926','1927','1898','1928','1900','1911']);
  const t = String(n).toLowerCase().normalize('NFD').replace(/[\u0300-\u036f]/g, '')
    .replace(/[^a-z0-9 ]/g, ' ').split(/\s+/).filter((w) => w && !STOP.has(w));
  return (t[0] || '').slice(0, 4);
};


/* ---- Chiamate alle API con cache condivisa, controllo dei limiti e frenata automatica ---- */
const MEMC = new Map();       // cache in memoria del Worker (la Cache API di Cloudflare NON funziona sugli indirizzi *.workers.dev)
const INFL = new Map();       // richieste identiche in corso: se ne fa una sola
const QUOTA = {};             // ultimi limiti dichiarati dalle API (intestazioni di risposta), per host
const BACKOFF = {};           // host -> ora fino alla quale non insistere (dopo errore 429)
const KEYST = {};             // stato di ogni chiave Highlightly: { rem: richieste rimaste, reset: secondi al rinnovo, until: in pausa fino a, n: usi }
const POOL = {};              // host -> numeri delle chiavi che condividono le richieste (HL_KEY, HL_KEY_2, ...)
const hdrNum = (h, re, not) => { for (const [k, v] of h.entries()) if (re.test(k) && !(not && not.test(k))) { const n = parseFloat(v); if (isFinite(n)) return n; } return null; };
function hlKeys(env) {          // chiavi Highlightly configurate: HL_KEY e, in piu', HL_KEY_2 ... HL_KEY_6 (variabili segrete del Worker)
  const out = []; [env.HL_KEY, env.HL_KEY_2, env.HL_KEY_3, env.HL_KEY_4, env.HL_KEY_5, env.HL_KEY_6].forEach((k, i) => { if (k && String(k).trim()) out.push({ id: i + 1, k: String(k).trim() }); });
  return out;
}
function pickKey(keys, skip) {   // sceglie la chiave con piu' richieste rimaste; salta quelle in pausa o gia' provate
  const now = Date.now(), ok = keys.filter((x) => !skip.has(x.id) && ((KEYST[x.id] && KEYST[x.id].until) || 0) < now);
  if (!ok.length) return null;
  ok.sort((a, b) => ((KEYST[b.id] && KEYST[b.id].rem != null ? KEYST[b.id].rem : 1e9) - (KEYST[a.id] && KEYST[a.id].rem != null ? KEYST[a.id].rem : 1e9)) || (((KEYST[a.id] || {}).n || 0) - ((KEYST[b.id] || {}).n || 0)));
  const x = ok[0]; const st = KEYST[x.id] || (KEYST[x.id] = {}); st.n = (st.n || 0) + 1; return x;
}
function noteQuota(host, h, keyId) {
  if (keyId != null) { const st = KEYST[keyId] || (KEYST[keyId] = {}); st.rem = hdrNum(h, /(remaining|available)/i, /minute/i); st.reset = hdrNum(h, /reset/i); st.at = Date.now(); if (st.rem === 0) st.until = Date.now() + Math.min(Math.max(st.reset || 60, 30), 3600) * 1000; }
  const q = QUOTA[host] || (QUOTA[host] = {});
  h.forEach((v, k) => { if (/(ratelimit|requests|requestcounter|retry-after|quota)/i.test(k)) q[k.toLowerCase()] = v; });
  q.letto = new Date().toISOString();
}
function ttlFor(host, base) {                    // allunga l'intervallo se le richieste rimaste scarseggiano: le distribuisce fino al rinnovo del limite
  const q = QUOTA[host] || {}, num = (re) => { for (const k in q) if (re.test(k)) { const n = parseFloat(q[k]); if (isFinite(n)) return n; } return null; };
  let rem = num(/(remaining|available)(?!.*minute)/), reset = num(/reset/);
  const perMin = num(/available.*minute/), ids = POOL[host];
  if (ids && ids.size) {                         // piu' chiavi: le richieste rimaste si sommano
    let s = 0, known = 0, rs = 0; ids.forEach((id) => { const k = KEYST[id]; if (k && k.rem != null && !((k.until || 0) > Date.now())) { s += k.rem; known++; rs = Math.max(rs, k.reset || 0); } });
    if (known) { rem = s; reset = rs || null; }
  }
  let t = base;
  if (rem != null && reset != null && reset > 0) t = Math.max(base, Math.ceil(reset / Math.max(1, rem - 3)));
  else if (rem != null && rem < 20) t = Math.max(base, base * 6);
  if (perMin != null && perMin <= 1) t = Math.max(t, 15);                  // limite "al minuto" (football-data.org): quasi esaurito, si aspetta un po'
  if ((BACKOFF[host] || 0) > Date.now()) t = Math.max(t, 60);
  return Math.min(t, 900);
}
async function getJSON(url, headers, ttl) {      // ttl: secondi, oppure funzione (dati) => secondi
  const host = new URL(url).host, now = Date.now(), hit = MEMC.get(url);
  const life = (d) => ttlFor(host, typeof ttl === 'function' ? ttl(d) : ttl) * 1000;
  if (hit && now - hit.at < life(hit.data)) return hit.data;
  if (INFL.has(url)) return INFL.get(url);
  const job = (async () => {
    const tried = new Set();
    try {
      for (;;) {
        const pick = typeof headers === 'function' ? headers(tried) : { headers, id: null };
        if (!pick) { if (hit) return hit.data; throw new Error('Nessuna chiave API disponibile per ' + host + ' (mancante o tutte in pausa)'); }
        const secs = ttlFor(host, typeof ttl === 'function' ? ttl(hit && hit.data) : ttl);
        const r = await fetch(url, { headers: pick.headers, cf: secs >= 30 ? { cacheTtl: secs, cacheEverything: true } : undefined });
        noteQuota(host, r.headers, pick.id);
        if (r.ok) {
          const data = await r.json();
          if (MEMC.size > 300) MEMC.clear();
          MEMC.set(url, { at: Date.now(), data });
          return data;
        }
        if (pick.id != null && [401, 403, 429].includes(r.status)) {          // questa chiave non funziona ora: si prova con un'altra
          const st = KEYST[pick.id] || (KEYST[pick.id] = {});
          st.until = Date.now() + (r.status === 429 ? 60000 : 300000); st.errore = r.status; tried.add(pick.id); continue;
        }
        if (r.status === 429) BACKOFF[host] = Date.now() + 60000;
        if (hit) return hit.data;                  // API satura o in errore: si continua con l'ultimo dato buono
        throw new Error('Errore ' + r.status + ' da ' + host + ': ' + (await r.text()).slice(0, 200));
      }
    } catch (e) { if (hit) return hit.data; throw e; }
    finally { INFL.delete(url); }
  })();
  INFL.set(url, job);
  return job;
}
const FD_ACTIVE = (m) => { const k = Date.parse(m.utcDate), n = Date.now(); return n >= k - 15 * 60000 && n <= k + 150 * 60000; };
const FD_TTL = (d) => d && d.matches && d.matches.some(FD_ACTIVE) ? 30 : 600;      // calendario: ogni 30 s quando c'e' una partita in corso o imminente, altrimenti ogni 10 minuti

const fdGet = (path, env, ttl) => getJSON(FD + path, { 'X-Auth-Token': env.FD_KEY }, ttl);
const hlGet = (path, env, ttl) => {
  const keys = hlKeys(env), base = (env.HL_BASE || 'https://soccer.highlightly.net').replace(/\/$/, ''), host = new URL(base).host;
  (POOL[host] || (POOL[host] = new Set())); keys.forEach((x) => POOL[host].add(x.id));
  const mk = (x) => { const h = { 'x-rapidapi-key': x.k }; if (env.HL_HOST) h['x-rapidapi-host'] = env.HL_HOST; return h; };
  return getJSON(base + path, (skip) => { const x = pickKey(keys, skip); return x ? { headers: mk(x), id: x.id } : null; }, ttl);
};

const parseTime = (t) => {
  const m = String(t || '').match(/(\d+)(?:\+(\d+))?/);
  return { elapsed: m ? +m[1] : 0, extra: m && m[2] ? +m[2] : 0 };
};
const scoreOf = (s) => {
  const m = String(s || '').match(/(\d+)\s*-\s*(\d+)/);
  return m ? { home: +m[1], away: +m[2] } : { home: null, away: null };
};
const shortState = (d) => {
  if (/^(Finished|Awarded)/.test(d)) return 'FT';
  if (/^(Not started|To be announced)$/.test(d)) return 'NS';
  if (/^(Postponed|Cancelled)$/.test(d)) return 'PST';
  return 'LIVE';
};

const ENT = { amp: '&', lt: '<', gt: '>', quot: '"', apos: "'", nbsp: ' ', rsquo: '\u2019', lsquo: '\u2018', rdquo: '\u201D', ldquo: '\u201C', hellip: '\u2026', ndash: '\u2013', mdash: '\u2014' };
// Decodifica le entità HTML (anche doppie, es. &amp;#39;) in modo generico
const decodeEnt = (s) => {
  let t = s;
  for (let i = 0; i < 3; i++) {
    const u = t.replace(/&(?:#(\d+)|#x([0-9a-f]+)|([a-z]+));/gi, (m, d, h, n) => {
      try { if (d) return String.fromCodePoint(+d); if (h) return String.fromCodePoint(parseInt(h, 16)); } catch (e) { return m; }
      return ENT[n.toLowerCase()] ?? m;
    });
    if (u === t) break; t = u;
  }
  return t;
};
const strip = (s) => decodeEnt((s || '').replace(/<!\[CDATA\[|\]\]>/g, '')).replace(/<[^>]+>/g, '').replace(/\s+/g, ' ').trim();

async function news() {
  const out = [];
  for (const f of NEWS_FEEDS) {
    try {
      const xml = await (await fetch(f.url, { cf: { cacheTtl: 600, cacheEverything: true } })).text();
      const items = xml.split(/<item[ >]/i).slice(1, 8);
      for (const it of items) {
        const tag = (t) => (it.match(new RegExp('<' + t + '[^>]*>([\\s\\S]*?)</' + t + '>', 'i')) || [])[1] || '';
        const img = (it.match(/<media:content[^>]*url="([^"]+)"/i) || it.match(/<enclosure[^>]*url="([^"]+)"/i) ||
                     it.match(/<img[^>]*src="([^"]+)"/i) || [])[1] || '';
        out.push({
          source: f.source,
          title: strip(tag('title')),
          link: strip(tag('link')),
          summary: strip(tag('description')).slice(0, 300),   // solo un breve estratto
          image: img,
          date: strip(tag('pubDate')),
        });
      }
    } catch (e) { /* feed non raggiungibile: lo salto */ }
  }
  const seen = new Set();   // elimina le notizie duplicate (stesso link in più feed)
  return out.filter((n) => n.title && !seen.has(n.link) && seen.add(n.link))
    .sort((a, b) => Date.parse(b.date) - Date.parse(a.date)).slice(0, 15);
}

/* ===================== IMMAGINI PER LE NOTIZIE =====================
 * Per ogni notizia cerca il "protagonista" nel titolo (e poi nell'estratto):
 *   1) giocatore o allenatore di una squadra di Serie A  -> sua foto
 *   2) dirigente / altra persona citata con nome e cognome -> sua foto
 *   3) squadra -> stemma (da football-data.org)
 *   4) campionato / coppa -> logo (da football-data.org, se disponibile)
 *   5) altrimenti -> logo della testata che ha pubblicato la notizia
 * Le FOTO arrivano solo da Wikipedia / Wikimedia Commons e solo se il file ha una licenza libera
 * (quasi sempre Creative Commons: va indicato l'autore, che il sito mostra nella pagina della notizia).
 * Le immagini presenti nei feed RSS NON vengono usate (sono foto delle testate, coperte da copyright).
 */
const WIKI = 'https://it.wikipedia.org/w/api.php';
const COMMONS = 'https://commons.wikimedia.org/w/api.php';
const WIKI_HEADERS = { 'User-Agent': 'LastminuteFootball/1.0 (progetto scolastico; foto da Wikipedia e Wikimedia Commons)' };
// Logo di Fantacalcio per le notizie sul fantacalcio: e' un marchio registrato SENZA licenza libera.
// Lascia false per usare al suo posto la foto/stemma pertinente o il logo della testata; metti true per attivarlo.
const LOGO_FANTACALCIO = false;
// Logo delle testate (icona del loro sito, presa da Google Favicon)
const FAVICON = (host) => 'https://www.google.com/s2/favicons?sz=128&domain=' + encodeURIComponent(host);
const SRC_HOST = { 'La Gazzetta dello Sport': 'gazzetta.it', 'Calciomercato.com': 'calciomercato.com', 'Gianluca Di Marzio': 'gianlucadimarzio.com' };
const sourceHost = (source, link) => {
  if (SRC_HOST[source]) return SRC_HOST[source];
  try { return new URL(link).hostname.replace(/^www\./, ''); } catch (e) { return ''; }
};
const PERSON_RE = /calciator|allenator|dirigent|president|direttore|portiere|difensore|centrocampista|attaccante|ex calcio/i;
const BOSS_RE = /allenator|dirigent|president|direttore/i;

// Memoria interna (resta valida finché il Worker è "caldo"): evita chiamate ripetute
const MEM = new Map();
async function memo(key, ttlMs, fn) {
  const h = MEM.get(key);
  if (h && h.exp > Date.now()) return h.v;
  if (MEM.size > 600) MEM.clear();
  const v = fn();
  MEM.set(key, { v, exp: Date.now() + ttlMs });
  try { return await v; } catch (e) { MEM.delete(key); throw e; }
}
const wikiGet = (u) => memo(u, 6 * 3600e3, async () => {
  const r = await fetch(u, { headers: WIKI_HEADERS, cf: { cacheTtl: 604800, cacheEverything: true } });
  if (!r.ok) throw new Error('Wikipedia/Commons ' + r.status);
  return r.json();
});

const fold = (s) => String(s || '').normalize('NFD').replace(/[\u0300-\u036f]/g, '')
  .replace(/ø/g, 'o').replace(/Ø/g, 'O').replace(/ł/g, 'l').replace(/Ł/g, 'L').replace(/đ/g, 'd').replace(/Đ/g, 'D')
  .replace(/ß/g, 'ss').replace(/æ/g, 'ae').replace(/[’‘`´]/g, "'");
const flat = (s) => fold(s).toLowerCase().replace(/[^a-z0-9]+/g, ' ').trim();
const escRe = (s) => s.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
const PARTICLES = new Set(['de', 'di', 'da', 'del', 'della', 'dal', 'van', 'von', 'dos', 'das', 'le', 'la', 'el', 'al', 'bin', 'ter', 'ten']);
const SUFFIX = new Set(['junior', 'jr', 'filho', 'neto', 'sr']);
const TEAM_STOP = new Set(['fc', 'ac', 'as', 'ss', 'ssc', 'us', 'sc', 'acf', 'cfc', 'calcio', 'afc', 'bc', '1898', '1900', '1905', '1907', '1909', '1911', '1913', '1926', '1927', '1928']);
const NICKS = { juventus: ['juve', 'bianconeri'], internazionale: ['inter', 'nerazzurri'], milan: ['rossoneri'], napoli: ['partenopei'], roma: ['giallorossi'], lazio: ['biancocelesti'], atalanta: ['orobici'], fiorentina: ['viola'], torino: ['granata'], sassuolo: ['neroverdi'] };
const COMPS = [
  { code: 'SA', name: 'Serie A', words: ['serie a'] },
  { code: 'CL', name: 'Champions League', words: ['champions league', 'champions'] },
  { code: 'PL', name: 'Premier League', words: ['premier league', 'premier'] },
  { code: 'PD', name: 'LaLiga', words: ['la liga', 'liga'] },
  { code: 'BL1', name: 'Bundesliga', words: ['bundesliga'] },
  { code: 'FL1', name: 'Ligue 1', words: ['ligue 1'] },
  { code: 'WC', name: 'Mondiali', words: ['mondiali', 'world cup', 'coppa del mondo'] },
  { code: 'EC', name: 'Europei', words: ['europei'] },
];
const NOT_NAME = new Set(['serie', 'champions', 'league', 'coppa', 'italia', 'mercato', 'calciomercato', 'europa', 'conference', 'premier', 'liga', 'bundesliga', 'nations', 'mondiali', 'europei', 'supercoppa', 'gazzetta', 'sky', 'dazn', 'var', 'lega', 'figc', 'uefa', 'fifa', 'ultima', 'ora', 'giornata', 'derby']);

// Rosa di tutte le squadre di Serie A (football-data.org) + emblemi dei campionati
function roster(env) {
  return memo('roster', 6 * 3600e3, async () => {
    const [td, cd] = await Promise.all([
      fdGet('/competitions/SA/teams?season=' + SEASON, env, 86400),
      fdGet('/competitions', env, 604800).catch(() => ({})),
    ]);
    const teams = [], byKey = new Map();
    const addPerson = (rawName, team, role) => {
      if (!rawName) return;
      const name = fold(rawName).trim(), toks = name.split(/\s+/).filter(Boolean);
      if (!toks.length) return;
      const person = { name: rawName.trim(), team, role };
      let last = toks.length - 1;
      while (last > 0 && SUFFIX.has(toks[last].toLowerCase())) last--;
      const keys = new Set();
      if (toks.length > 1) keys.add(toks.join(' '));
      if (last > 0 && PARTICLES.has(toks[last - 1].toLowerCase())) keys.add(toks[last - 1] + ' ' + toks[last]);
      keys.add(toks[last]);
      for (const k of keys) {
        if (k.replace(/\s/g, '').length < 4) continue;
        if (!byKey.has(k)) byKey.set(k, []);
        byKey.get(k).push(person);
      }
    };
    for (const t of td.teams || []) {
      const core = flat(t.name).split(' ').filter((w) => !TEAM_STOP.has(w));
      const al = new Set([core.join(' '), flat(t.shortName || '')]);
      if (core[0] && core[0].length >= 4) al.add(core[0]);
      for (const n of NICKS[core[0]] || []) al.add(n);
      const team = { id: t.id, name: t.shortName || t.name, crest: t.crest || '', aliases: [...al].filter((a) => a.length >= 3) };
      teams.push(team);
      addPerson(t.coach?.name, team, 'coach');
      for (const pl of t.squad || []) addPerson(pl.name, team, 'player');
    }
    const emblems = {};
    for (const c of cd.competitions || []) if (c.code && c.emblem) emblems[c.code] = c.emblem;
    return { teams, byKey, emblems };
  });
}

const findWord = (text, word) => {
  const m = new RegExp('(?:^| )' + escRe(word) + '(?: |$)').exec(text);
  return m ? m.index + (m[0][0] === ' ' ? 1 : 0) : -1;
};
function findTeams(fl, R) {
  const hits = [];
  for (const t of R.teams) {
    let best = -1;
    for (const a of t.aliases) { const p = findWord(fl, a); if (p >= 0 && (best < 0 || p < best)) best = p; }
    if (best >= 0) hits.push({ pos: best, team: t });
  }
  return hits.sort((a, b) => a.pos - b.pos);
}
const KEYRE = new Map();
function keyRe(k) {
  if (KEYRE.has(k)) return KEYRE.get(k);
  const part = k.split(' ').map((t) => {
    const v = new Set([t, t.toUpperCase()]);
    if (PARTICLES.has(t.toLowerCase())) { v.add(t.toLowerCase()); v.add(t[0].toUpperCase() + t.slice(1).toLowerCase()); }
    return '(?:' + [...v].map(escRe).join('|') + ')';
  }).join('\\s+');
  const re = new RegExp('(^|[^A-Za-z])' + part + "(?![A-Za-z])");
  KEYRE.set(k, re);
  return re;
}
function findPersons(raw, R) {
  const low = raw.toLowerCase(), hits = [];
  for (const [k, list] of R.byKey) {
    if (!low.includes(k.toLowerCase())) continue;
    const m = keyRe(k).exec(raw);
    if (m) hits.push({ pos: m.index + m[1].length, list });
  }
  return hits.sort((a, b) => a.pos - b.pos);
}
function pickPerson(hit, teamsFound) {
  if (hit.list.length === 1) return hit.list[0];
  const byTeam = hit.list.filter((p) => teamsFound.some((t) => t.id === p.team.id));
  return byTeam.length === 1 ? byTeam[0] : null;   // cognome ambiguo: meglio nessuna foto che quella sbagliata
}

// Credito dell'autore e controllo licenza su Wikimedia Commons (false = file non libero)
async function commonsCredit(pg) {
  const wp = 'https://it.wikipedia.org/wiki/' + encodeURIComponent(String(pg.title).replace(/ /g, '_'));
  const fallback = { text: 'Wikipedia', license: '', url: wp };
  if (!pg.pageimage) return fallback;
  try {
    const u = COMMONS + '?' + new URLSearchParams({ action: 'query', format: 'json', formatversion: '2', titles: 'File:' + pg.pageimage, prop: 'imageinfo', iiprop: 'extmetadata', iiextmetadatafilter: 'LicenseShortName|Artist|NonFree' });
    const md = (await wikiGet(u)).query?.pages?.[0]?.imageinfo?.[0]?.extmetadata;
    if (!md) return fallback;
    const lic = md.LicenseShortName?.value || '';
    if (String(md.NonFree?.value).toLowerCase() === 'true' || /fair use|non-?free/i.test(lic)) return false;
    return { text: strip(md.Artist?.value || '').slice(0, 60) || 'Wikimedia Commons', license: lic, url: 'https://commons.wikimedia.org/wiki/File:' + encodeURIComponent(pg.pageimage) };
  } catch (e) { return fallback; }
}
// Cerca su Wikipedia una persona e ne restituisce la foto libera (solo se il nome corrisponde e la pagina descrive un uomo di calcio)
async function wikiPerson(query, tokens, descRe) {
  const u = WIKI + '?' + new URLSearchParams({ action: 'query', format: 'json', formatversion: '2', generator: 'search', gsrsearch: query, gsrlimit: '6', prop: 'pageimages|description', piprop: 'thumbnail|name', pithumbsize: '720', pilicense: 'free' });
  const pages = ((await wikiGet(u)).query?.pages || []).slice().sort((a, b) => (a.index || 99) - (b.index || 99));
  for (const pg of pages) {
    const tt = flat(pg.title).split(' ');
    if (!tokens.every((t) => tt.includes(t))) continue;
    if (!descRe.test(pg.description || '')) continue;
    if (!pg.thumbnail || pg.thumbnail.width < 300) continue;      // solo immagini ben definite
    const credit = await commonsCredit(pg);
    if (credit === false) continue;
    return { url: pg.thumbnail.source, subject: pg.title, credit };
  }
  return null;
}
const nameTokens = (n) => { const t = flat(n).split(' ').filter(Boolean); return t.length > 1 ? [t[0], t[t.length - 1]] : t; };

const NAME_RE = /[A-ZÀ-ÖØ-Þ][\p{L}'’-]+(?:\s+(?:(?:de|di|da|del|della|dal|van|von|dos|le|la|el)\s+)?[A-ZÀ-ÖØ-Þ][\p{L}'’-]+)+/gu;
const SPEAKER_RE = /(?:^|[-–—,]\s*)([A-ZÀ-ÖØ-Þ][\p{L}'’-]{3,})\s*:/u;

async function pickImage(title, summary, env, dbg, source, link) {
  let R;
  try { R = await roster(env); } catch (e) { dbg.rosterError = String(e.message || e); R = { teams: [], byKey: new Map(), emblems: {} }; }
  const logo = (url, subject) => ({ type: 'logo', url, subject });

  // 0) notizie sul fantacalcio -> logo di Fantacalcio (solo se attivato)
  if (LOGO_FANTACALCIO && findWord(flat(title + ' ' + summary), 'fantacalcio') >= 0) {
    return { type: 'logo', kind: 'icon', url: FAVICON('fantacalcio.it'), subject: 'Fantacalcio' };
  }

  for (const st of [{ text: title, deep: true }, { text: summary, deep: false }]) {
    if (!st.text) continue;
    const raw = fold(st.text), fl = flat(st.text);
    const teamHits = findTeams(fl, R), teams = teamHits.map((x) => x.team);
    dbg[st.deep ? 'title' : 'summary'] = { teams: teams.map((t) => t.name) };

    // 1) giocatore o allenatore delle squadre di Serie A
    for (const h of findPersons(raw, R)) {
      const p = pickPerson(h, teams);
      if (!p) continue;
      dbg.person = p.name;
      try {
        const ph = await wikiPerson('"' + p.name + '" calcio', nameTokens(p.name), PERSON_RE);
        if (ph) return { type: 'photo', ...ph };
      } catch (e) { dbg.wikiError = String(e.message || e); }
      if (p.team.crest) return logo(p.team.crest, p.team.name);
      break;
    }
    // 2) dirigenti e altre persone (solo nel titolo): nome e cognome, oppure "Cognome:" con una squadra citata
    if (st.deep) {
      const cands = [];
      for (const m of st.text.matchAll(NAME_RE)) {
        const f = flat(m[0]), toks = f.split(' ');
        if (toks.some((t) => NOT_NAME.has(t)) || findTeams(f, R).length) continue;
        cands.push({ q: '"' + m[0] + '" calcio', tokens: nameTokens(m[0]), re: PERSON_RE, label: m[0] });
      }
      const sp = SPEAKER_RE.exec(st.text);
      if (sp && teams.length && !findTeams(flat(sp[1]), R).length && !NOT_NAME.has(flat(sp[1]))) {
        cands.push({ q: sp[1] + ' ' + teams[0].name + ' dirigente', tokens: [flat(sp[1])], re: BOSS_RE, label: sp[1] });
      }
      for (const c of cands.slice(0, 2)) {
        try {
          const ph = await wikiPerson(c.q, c.tokens, c.re);
          if (ph) { dbg.person = c.label; return { type: 'photo', ...ph }; }
        } catch (e) { dbg.wikiError = String(e.message || e); }
      }
    }
    // 3) squadra -> stemma
    for (const t of teams) if (t.crest) return logo(t.crest, t.name);
    // 4) campionato / coppa -> logo
    for (const c of COMPS) {
      if (R.emblems[c.code] && c.words.some((w) => findWord(fl, w) >= 0)) return logo(R.emblems[c.code], c.name);
    }
  }
  // 5) nessun protagonista riconosciuto -> logo della testata che ha pubblicato la notizia
  const host = sourceHost(source, link);
  if (host) return { type: 'logo', kind: 'icon', url: FAVICON(host), subject: source || host };
  return { type: 'none' };
}

/* ===================== FORMAZIONI (Highlightly /lineups/{id}) ===================== */
const lpName = (v) => typeof v === 'string' ? v : (v?.name || v?.player?.name || '');
function normLineups(raw) {
  if (Array.isArray(raw)) raw = raw[0] || {};
  if (raw && raw.data && !raw.homeTeam) raw = Array.isArray(raw.data) ? (raw.data[0] || {}) : raw.data;
  const side = (t) => {
    if (!t || typeof t !== 'object') return null;
    const mapP = (p) => { const q = p && p.player ? { ...p.player, ...p } : (p || {}); const nm = lpName(q.name ?? q); return { name: nm, raw: nm, number: q.number ?? q.shirtNumber ?? q.jerseyNumber ?? q.shirt ?? null, pos: String(q.position || q.pos || q.role || '') }; };
    const il = t.initialLineup || t.startingXI || t.starters || t.lineup;
    let rows = null, flat = null;
    if (Array.isArray(il) && il.length && Array.isArray(il[0])) rows = il.map((r) => r.map(mapP));
    else if (Array.isArray(il) && il.length) flat = il.map(mapP);
    if (!rows && !flat) return null;
    const sb = t.substitutes || t.bench || t.subs, bench = Array.isArray(sb) ? sb.flat().filter((x) => x && typeof x === 'object').map(mapP) : [];
    return { formation: String(t.formation || ''), rows, flat, bench };
  };
  const home = side(raw && raw.homeTeam), away = side(raw && raw.awayTeam);
  return home || away ? { home, away } : null;
}

/* ---- Verifica dei nomi con le rose ufficiali (football-data.org) e lato dei ruoli ---- */
const posLat = (s) => {                          // lato indicato da un ruolo: -1 sinistra, +1 destra, 0 centro, null sconosciuto
  const t = String(s || '').toLowerCase().replace(/[-_]/g, ' '); if (!t.trim()) return null;
  const w = t.split(/[^a-z]+/).filter(Boolean), has = (...a) => a.some((x) => w.includes(x));
  if (/\bleft\b|sinistr/.test(t) || has('lb', 'lwb', 'lw', 'lm', 'lf', 'ls', 'la')) return -1;
  if (/\bright\b|destr/.test(t) || has('rb', 'rwb', 'rw', 'rm', 'rf', 'rs', 'ra')) return 1;
  if (has('lcb', 'lcm', 'ldm', 'lam')) return -0.5;
  if (has('rcb', 'rcm', 'rdm', 'ram')) return 0.5;
  if (/cent(re|er|ral)/.test(t) || has('cb', 'cm', 'cdm', 'cam', 'cf', 'st', 'ss', 'gk')) return 0;
  return null;
};
function matchSquad(name, squad) {               // trova il giocatore nella rosa: restituisce { m, s } oppure null (mai nomi inventati)
  const raw = flat(name).split(' ').filter(Boolean), toks = raw.filter((t) => t.length > 1), ini = raw.filter((t) => t.length === 1);
  if (!toks.length) return null;
  let best = null, bs = 0, tie = false;
  for (const m of squad) {
    const mt = flat(m.name).split(' ').filter(Boolean); if (!mt.length) continue;
    let s = 0;
    if (flat(name) === flat(m.name)) s = 4;
    else if (toks.length >= 2 && toks.every((t) => mt.includes(t))) s = 3;
    else if (mt.length >= 2 && mt.every((t) => raw.includes(t))) s = 3;
    else if (toks.some((t) => mt.includes(t) && t === toks[toks.length - 1])) s = ini.length ? (ini.every((c) => mt[0].startsWith(c)) ? 2 : 0) : 1.5;
    if (s > bs) { best = m; bs = s; tie = false; } else if (s === bs && s > 0) tie = true;
  }
  return best && bs >= 1.5 && !(tie && bs < 3) ? { m: best, s: bs } : null;
}
const fixName = (name, canon) => {              // stessa persona: riprende la grafia ufficiale (accenti, maiuscole)
  const ct = String(canon).split(/\s+/);
  return String(name).split(/\s+/).map((t) => ct.find((c) => flat(c) === flat(t)) || t).join(' ');
};
const allPl = (side) => !side ? [] : side.rows ? side.rows.flat() : (side.flat || []);
function verifyLineups(L, squads, hk, ak) {
  if (!L) return;
  const sqH = squads[hk] || [], sqA = squads[ak] || [];
  if (!sqH.length || !sqA.length) { L.verification = { stato: 'non-verificabile' }; return; }        // senza rose ufficiali non si puo' verificare
  const cnt = (side, sq) => allPl(side).filter((p) => matchSquad(p.name, sq)).length;
  if (cnt(L.home, sqA) > cnt(L.home, sqH) + 3 && cnt(L.away, sqH) > cnt(L.away, sqA) + 3) { [L.home, L.away] = [L.away, L.home]; L.swapped = true; }
  const mark = (side, sq) => [...allPl(side), ...((side && side.bench) || [])].forEach((p) => {
    const r = matchSquad(p.name, sq), l1 = posLat(p.pos);
    if (r) { p.ok = true; p.name = fixName(p.name, r.m.name); }
    else p.ok = false;
    const l2 = l1 == null && r ? posLat(r.m.pos) : null;        // se il ruolo dei dati non indica il lato, si usa il ruolo abituale della rosa ufficiale
    p.lat = l1 != null ? l1 : l2; p.latS = l1 != null;
  });
  mark(L.home, sqH); mark(L.away, sqA);
  const stat = (side) => { const a = allPl(side); return { trovati: a.filter((p) => p.ok).length, totali: a.length }; };
  const sh = stat(L.home), sa = stat(L.away);
  L.verification = { stato: 'verificata', casa: sh, ospite: sa };
  const bad = (s) => s.totali > 0 && s.trovati / s.totali < 0.6;     // meno del 60% dei nomi nella rosa ufficiale: la formazione non e' attendibile e non si mostra
  if (bad(sh)) { L.dropped = { ...(L.dropped || {}), home: true }; L.home = null; }
  if (bad(sa)) { L.dropped = { ...(L.dropped || {}), away: true }; L.away = null; }
}

/* ===================== AZIONI DEI GIOCATORI (icone nelle formazioni) E SOSTITUZIONI ===================== */
const evKind = (t) => {
  const s = String(t || '').toLowerCase();
  if (/own.?goal/.test(s)) return 'og';
  if (/miss/.test(s) && /pen/.test(s)) return 'miss';          // "Missed Penalty": tiro fuori O parato, i dati non distinguono
  if (/sav/.test(s) && /pen/.test(s)) return 'saved';          // solo se il fornitore lo indica esplicitamente
  if (s === 'penalty') return 'pen';
  if (/subst/.test(s)) return 'sub';
  if (/yellow/.test(s) && /red/.test(s)) return 'red';
  if (/red/.test(s)) return 'red';
  if (/yellow/.test(s)) return 'yellow';
  if (s === 'goal') return 'goal';
  return null;
};
const sidePl = (S) => S ? [...allPl(S), ...(S.bench || [])] : [];
function pmatch(name, players) {                                  // trova il giocatore delle formazioni a cui si riferisce un nome degli eventi
  if (!name || !players.length) return null;
  const r = matchSquad(name, players.map((p) => ({ name: p.raw || p.name, ref: p })));
  return r ? r.m.ref : null;
}
const isGK = (p) => /^g/i.test(p.pos || '');
function buildActs(L, evs, scoreStr, started) {
  const res = { subs: [], gk: false };
  const sides = { h: L && L.home, a: L && L.away };
  ['h', 'a'].forEach((k) => sidePl(sides[k]).forEach((p) => { p.acts = { g: 0, pg: 0, a: 0, y: 0, r: 0, pm: 0, ps: 0, c: 0, cs: false, on: null, off: null }; }));
  const T = (e) => e.min + (e.extra || 0) / 100;
  const sorted = [...evs].sort((x, y) => T(x) - T(y));
  // -- sostituzioni: chi esce e' chi era in campo (titolare), chi entra e' chi era in panchina: la direzione si ricava dalle formazioni, mai dedotta dall'ordine dei dati
  const onPitch = { h: new Set(allPl(sides.h)), a: new Set(allPl(sides.a)) };
  for (const e of sorted.filter((x) => x.kind === 'sub')) {
    const players = sidePl(sides[e.side]), names = [...new Set([e.player, e.other, e.assist].filter(Boolean))].slice(0, 2);
    const [n1, n2] = names, p1 = pmatch(n1, players), p2 = pmatch(n2, players);
    let inP = null, outP = null, inN = null, outN = null, dir = false;
    const on = onPitch[e.side];
    if (p1 && p2) { if (on.has(p1) && !on.has(p2)) { outP = p1; inP = p2; dir = true; } else if (on.has(p2) && !on.has(p1)) { outP = p2; inP = p1; dir = true; } }
    else if (p1 || p2) { const f = p1 || p2, o = p1 ? n2 : n1; if (on.has(f)) { outP = f; inN = o; dir = !!o; } else if ((sides[e.side] && (sides[e.side].bench || []).includes(f))) { inP = f; outN = o; dir = !!o; } }
    if (dir) { if (outP) { on.delete(outP); outP.acts.off = e.min; } if (inP) { on.add(inP); inP.acts.on = e.min; } }
    const nm = (p, n) => p ? (p.ok ? p.name : p.raw || p.name) : n || '';
    res.subs.push({ min: e.min, extra: e.extra || 0, side: e.side, dir, a: dir ? nm(inP, inN) : (n1 || ''), b: dir ? nm(outP, outN) : (n2 || '') });
  }
  // -- gol, assist, cartellini, rigori
  for (const e of sorted) {
    const S = sides[e.side], players = sidePl(S);
    if (e.kind === 'goal' || e.kind === 'pen') { const p = pmatch(e.player, players); if (p) { p.acts.g++; if (e.kind === 'pen') p.acts.pg++; } if (e.kind === 'goal') { const q = pmatch(e.assist, players); if (q) q.acts.a++; } }
    else if (e.kind === 'yellow') { const p = pmatch(e.player, players); if (p) p.acts.y++; }
    else if (e.kind === 'red') { const p = pmatch(e.player, players); if (p) p.acts.r++; }
    else if (e.kind === 'miss') { const p = pmatch(e.player, players); if (p) p.acts.pm++; }
  }
  // -- portieri: gol subiti, porta inviolata, rigori parati (solo con dati sicuri: punteggio finale coerente con gli eventi)
  const m = String(scoreStr || '').match(/(\d+)\s*[-:]\s*(\d+)/);
  if (m && started) {
    const sc = { h: +m[1], a: +m[2] };
    const own = evs.filter((x) => x.kind === 'og'), base = { h: 0, a: 0 };
    evs.filter((x) => x.kind === 'goal' || x.kind === 'pen').forEach((x) => { base[x.side]++; });
    const tryOwn = (flip) => { const t = { ...base }; own.forEach((x) => { t[flip ? x.side : (x.side === 'h' ? 'a' : 'h')]++; }); return t; };   // flip=false: l'evento e' della squadra che ha fatto autogol
    const okA = tryOwn(false), okB = tryOwn(true);
    const ok = (t) => t.h === sc.h && t.a === sc.a;
    const credit = ok(okA) ? false : ok(okB) ? true : null;        // come il fornitore assegna gli autogol: si sceglie l'interpretazione che torna col punteggio
    if (credit !== null) {
      const conceded = { h: [], a: [] };                          // minuti dei gol subiti da ciascuna squadra
      evs.filter((x) => x.kind === 'goal' || x.kind === 'pen').forEach((x) => conceded[x.side === 'h' ? 'a' : 'h'].push(T(x)));
      own.forEach((x) => conceded[(credit ? x.side : (x.side === 'h' ? 'a' : 'h')) === 'h' ? 'a' : 'h'].push(T(x)));
      let all = true;
      ['h', 'a'].forEach((k) => {
        const S = sides[k]; if (!S) { all = false; return; }
        const gks = sidePl(S).filter((p) => isGK(p) && (allPl(S).includes(p) || p.acts.on != null));
        if (!gks.length) { all = false; return; }
        gks.forEach((g) => { g.acts._from = g.acts.on != null ? g.acts.on : 0; g.acts._to = g.acts.off != null ? g.acts.off + 0.99 : 999; });
        conceded[k].forEach((t) => { const g = gks.filter((x) => x.acts._from <= t && t <= x.acts._to).sort((x, y) => y.acts._from - x.acts._from)[0]; if (g) g.acts.c++; else all = false; });
        gks.forEach((g) => { g.acts.cs = g.acts.c === 0; });
      });
      res.gk = all;
      if (!all) ['h', 'a'].forEach((k) => sidePl(sides[k]).forEach((p) => { p.acts.c = 0; p.acts.cs = false; }));
    }
  }
  ['h', 'a'].forEach((k) => sidePl(sides[k]).forEach((p) => {
    delete p.acts._from; delete p.acts._to;
    const a = p.acts; if (!(a.g || a.a || a.y || a.r || a.pm || a.ps || a.c || a.cs || a.on != null || a.off != null)) delete p.acts;
  }));
  return res;
}

export default {
  async fetch(req, env) {
    const cors = {
      'Access-Control-Allow-Origin': env.ALLOWED_ORIGIN || '*',
      'Content-Type': 'application/json; charset=utf-8',
    };
    const send = (data, code = 200) => new Response(JSON.stringify(data), { status: code, headers: cors });
    if (req.method === 'OPTIONS') return new Response(null, { headers: cors });
    const url = new URL(req.url);
    const p = url.pathname;
    const today = new Date().toISOString().slice(0, 10);

    try {
      // Calendario e risultati (football-data.org, cache 10 minuti)
      if (p === '/api/matches') return send(await fdGet('/competitions/SA/matches?season=' + SEASON, env, FD_TTL));

      // Partite di oggi con punteggi (Highlightly). Chiama l'API solo se c'e' una partita in corso
      if (p === '/api/live') {
        const all = await fdGet('/competitions/SA/matches?season=' + SEASON, env, FD_TTL);
        const now = Date.now();
        const active = all.matches.some((m) => {
          const k = Date.parse(m.utcDate);
          return now >= k - 5 * 60000 && now <= k + 140 * 60000;
        });
        if (!active) return send({ response: [] });
        const r = await hlGet(`/matches?leagueId=${HL_LEAGUE}&date=${today}&limit=100`, env, LIVE_TTL);
        return send({
          response: (r.data || []).map((m) => {
            const sc = scoreOf(m.state?.score?.current);
            return {
              teams: { home: { name: m.homeTeam.name }, away: { name: m.awayTeam.name } },
              fixture: { date: m.date, status: { short: shortState(m.state?.description || ''), elapsed: m.state?.clock ?? null } },
              goals: sc, events: [],
            };
          }),
        });
      }

      // Dettaglio di una partita: eventi, statistiche, giocatori migliori
      if (p === '/api/detail') {
        const hk = tkey(url.searchParams.get('home') || '');
        const ak = tkey(url.searchParams.get('away') || '');
        const date = (url.searchParams.get('date') || '').slice(0, 10);
        const past = date < today;
        const list = await hlGet(`/matches?leagueId=${HL_LEAGUE}&date=${date}&limit=100`, env, past ? 21600 : 60);
        const f = (list.data || []).find((x) => tkey(x.homeTeam.name) === hk && tkey(x.awayTeam.name) === ak);
        if (!f) return send({ events: [], stats: [], top: [] });
        // Quanto spesso richiedere i dati secondo lo stato della partita: ogni LIVE_TTL secondi solo mentre si gioca
        const ss = shortState(f.state?.description || ''), fin = past || ['FT', 'AET', 'PEN'].includes(ss), ns = !fin && ['NS', 'TBD', 'PST'].includes(ss);
        const dTtl = past ? 86400 : fin ? 600 : ns ? 60 : LIVE_TTL, lTtl = fin ? 86400 : ns ? 90 : 1800;
        let d = await hlGet('/matches/' + f.id, env, dTtl);
        if (Array.isArray(d)) d = d[0] || {};
        // Diagnostica: aggiungi &debug=1 all'indirizzo per vedere i dati grezzi di Highlightly
        if (url.searchParams.get('debug') && !['lineups', 'eventi'].includes(url.searchParams.get('debug'))) return send({ raw: { statistics: d.statistics, topPlayers: { home: d.homeTeam?.topPlayers, away: d.awayTeam?.topPlayers }, events: (d.events || []).slice(0, 6) } });

        const events = (d.events || []).map((e) => {
          let type = null, detail = '';
          if (e.type === 'Goal') { type = 'Goal'; detail = 'Normal Goal'; }
          else if (e.type === 'Own Goal') { type = 'Goal'; detail = 'Own Goal'; }
          else if (e.type === 'Penalty') { type = 'Goal'; detail = 'Penalty'; }
          else if (e.type === 'Yellow Card' || e.type === 'Red Card') { type = 'Card'; detail = e.type; }
          const personName = (v) => typeof v === 'string' ? v : (v?.name || v?.player?.name || '');
          const assist = personName(e.assist) || personName(e.assistPlayer) || personName(e.assistant) || personName(e.assistedBy) || personName(e.assistingPlayer) || personName(e.assist_player);
          return type ? { time: parseTime(e.time), team: { name: e.team?.name || '' }, player: { name: personName(e.player) }, assist: assist ? { name: assist } : null, type, detail } : null;
        }).filter(Boolean);

        const st = d.statistics || [];
        const sh = st.find((s) => tkey(s.team?.name || '') === hk) || st[0];
        const sa = st.find((s) => tkey(s.team?.name || '') === ak) || st[1];
        const stats = sh && sa ? (sh.statistics || []).map((s) => ({
          l: s.displayName, h: s.value,
          a: ((sa.statistics || []).find((x) => x.displayName === s.displayName) || {}).value ?? null,
        })) : [];

        const pl = (t) => (t?.topPlayers || []).slice(0, 5).map((x) => ({
          name: x.name, position: x.position || '',
          stats: (x.statistics || []).filter((s) => typeof s.value !== 'object').map((s) => ({ name: s.name, value: s.value })),
        }));
        const top = [
          { team: f.homeTeam.name, list: pl(d.homeTeam) },
          { team: f.awayTeam.name, list: pl(d.awayTeam) },
        ];
        // Colori sociali e rose (football-data.org) + formazioni (Highlightly): se non disponibili restano vuoti
        const colors = {}, squads = {};
        try {
          const td = await fdGet(`/competitions/SA/teams?season=${SEASON}`, env, 86400);
          for (const t of td.teams || []) for (const n of [t.name, t.shortName]) if (n) {
            colors[tkey(n)] = t.clubColors || '';
            squads[tkey(n)] = (t.squad || []).map((x) => ({ name: x.name || '', pos: x.position || '' }));
          }
        } catch (e) { /* senza rose non c'e' verifica dei nomi e le maglie restano neutre */ }
        let lineups = null, lineupsNote = '', rawL = null;
        try { rawL = await hlGet('/lineups/' + f.id, env, lTtl); lineups = normLineups(rawL); }
        catch (e) { lineupsNote = String(e.message || e).slice(0, 200); }
        verifyLineups(lineups, squads, hk, ak);
        // Azioni dei giocatori (icone), sostituzioni: calcolate dagli eventi veri; senza dati certi non si mostra nulla
        const evAll = (d.events || []).map((e) => { const tm = parseTime(e.time), nm = (v) => lpName(v);
          return { side: tkey(e.team?.name || '') === hk ? 'h' : 'a', kind: evKind(e.type), min: tm.elapsed || 0, extra: tm.extra || 0, player: nm(e.player), assist: nm(e.assist) || nm(e.assistPlayer) || nm(e.assistingPlayer), other: nm(e.substituted) };
        }).filter((e) => e.kind);
        let subs = [];
        try { subs = buildActs(lineups, evAll, f.state?.score?.current, !ns).subs; } catch (err) { subs = []; }
        if (url.searchParams.get('debug') === 'eventi') return send({ tipi_eventi_nel_fornitore: Object.entries((d.events || []).reduce((o, e) => { o[e.type] = (o[e.type] || 0) + 1; return o; }, {})), esempio_sostituzione: (d.events || []).find((e) => /subst/i.test(e.type)) || null, azioni_calcolate: evAll, sostituzioni: subs });
        if (url.searchParams.get('debug') === 'lineups') return send({ raw: rawL, lineups, rose: { casa: (squads[hk] || []).length, ospite: (squads[ak] || []).length }, lineupsNote });
        return send({ events, stats, top, lineups, colors, lineupsNote, subs });
      }

      // Diagnostica: mostra il piano Highlightly e alcune partite (facoltativo: ?date=2026-10-04)
      if (p === '/api/status') {
        const date = url.searchParams.get('date') || today;
        const r = await hlGet(`/matches?leagueId=${HL_LEAGUE}&date=${date}&limit=5`, env, 30);
        const hlHost = new URL((env.HL_BASE || 'https://soccer.highlightly.net')).host;
        return send({ date, plan: r.plan, pagination: r.pagination, partite: (r.data || []).map((m) => m.homeTeam.name + ' - ' + m.awayTeam.name),
          aggiornamento: { highlightly_secondi: ttlFor(hlHost, LIVE_TTL), footballdata_secondi: ttlFor('api.football-data.org', 30), nota: 'Se i secondi salgono, le API stanno finendo le richieste disponibili: il Worker rallenta da solo.' },
          chiavi_highlightly: hlKeys(env).map((x) => { const k = KEYST[x.id] || {}; return { chiave: x.id === 1 ? 'HL_KEY' : 'HL_KEY_' + x.id, richieste_rimaste: k.rem != null ? k.rem : 'sconosciuto', rinnovo_tra_secondi: k.reset != null ? k.reset : null, in_pausa: (k.until || 0) > Date.now(), ultimo_errore: k.errore || null, usi: k.n || 0 }; }),
          limiti_api: QUOTA, in_pausa: Object.keys(BACKOFF).filter((h) => BACKOFF[h] > Date.now()) });
      }

      if (p === '/api/news') return send(await news());

      // Immagine pertinente per una notizia: /api/newsimg?t=<titolo>&s=<estratto>&src=<testata>&l=<link>   (&debug=1 per la diagnosi)
      if (p === '/api/newsimg') {
        const t = (url.searchParams.get('t') || '').slice(0, 300), s = (url.searchParams.get('s') || '').slice(0, 400);
        const src = (url.searchParams.get('src') || '').slice(0, 80), lk = (url.searchParams.get('l') || '').slice(0, 400);
        const dbg = {};
        if (url.searchParams.get('debug')) { const r = await pickImage(t, s, env, dbg, src, lk); return send({ result: r, debug: dbg }); }
        const res = await memo('img|' + t + '|' + s + '|' + src, 6 * 3600e3, () => pickImage(t, s, env, dbg, src, lk));
        return new Response(JSON.stringify(res), { headers: { ...cors, 'Cache-Control': 'public, max-age=' + (res.type === 'none' ? 1800 : 86400) } });
      }

      return send({ ok: true, version: 'v10-azioni-sostituzioni', routes: ['/api/matches', '/api/live', '/api/detail', '/api/news', '/api/newsimg', '/api/status'] });
    } catch (e) {
      return send({ error: String(e.message || e) }, 502);
    }
  },
};
